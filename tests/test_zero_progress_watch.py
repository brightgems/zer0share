"""t189: 整轮零进度必须升级 ERROR, 不能只留一行 INFO。

真根因证据 (2026-11-14 实测, etf_share_size):
  游标卡 20101029 一个月。每晚 pipeline.log 只有一行
  `etf_share_size: done total=250 success=0 empty=1 skipped=249 elapsed=00:00:02`
  —— 没有 ERROR、没有 WARNING, 因为：
    * 20101101 上游恒返 0 行 (真空日, 不是拥塞)
    * write_empty=False -> 真空日不落盘 -> advance_frontier 遇首个缺分区 break
    * 自动窗口又以游标为起点 (cursor+250 交易日) -> 每轮重扫同样 250 天全 skip
  结果是自锁死循环, 磁盘 max 停在 20261102 之后 8 个交易日一格没进。

本测守住的是**可观测性**这条底线: 只要有「success=0 且游标不动 且仍有未落盘日」
就必须 logger.error + 通知, 而不是靠人肉翻日志。
"""
from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from zer0share.query.repository import DailyTableSpec
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import DailySyncJob
from zer0share.trading_calendar import TradingCalendar


SPEC = DailyTableSpec(
    name="zp_tbl", first_date="20240101",
    columns=["ts_code", "trade_date"],
    path_parts=("stock", "zp_tbl"),
    parquet_pattern="date=*/data.parquet",
    sync_table="zp_tbl",
    order_by="ts_code, trade_date",
)


def _runtime(tmp_path, today="20240105"):
    meta = MetaStore(tmp_path / "meta.duckdb")
    cal_dir = tmp_path / "stock" / "trade_cal" / "exchange=SSE"
    cal_dir.mkdir(parents=True, exist_ok=True)
    cal_df = pd.DataFrame({
        "exchange": ["SSE"] * 5,
        "cal_date": ["20240101", "20240102", "20240103", "20240104", "20240105"],
        "is_open": [False, True, True, True, True],
        "pretrade_date": ["20231229", "20231229", "20240102", "20240103", "20240104"],
    })
    pq.write_table(pa.Table.from_pandas(cal_df, preserve_index=False),
                   cal_dir / "data.parquet")
    cal = TradingCalendar(meta, today_fn=lambda: today)
    cal.load_from_parquet(tmp_path, ["SSE"])
    meta.update_last_date("trade_cal", today)
    return SyncRuntime(calendar=cal, notifier=MagicMock(), meta=meta), meta


def _mk(tmp_path, fetch, write_empty):
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    job = DailySyncJob(table_name=SPEC.name, spec=SPEC, fetch=fetch,
                       store=store, write_empty=write_empty)
    return job, store


def _df(day, n=3):
    return pd.DataFrame({"ts_code": [f"{i:06d}.SZ" for i in range(n)],
                         "trade_date": [day] * n})


def test_zero_progress_logs_error_and_notifies(tmp_path, monkeypatch):
    """write_empty=False + 上游恒空 -> 整轮零进度, 必须 ERROR + 通知。"""
    rt, meta = _runtime(tmp_path)
    # 游标已在 20240102 (有分区), 后续每日上游恒返空。
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    store.write("20240102", _df("20240102"))
    meta.update_last_date(SPEC.name, "20240102")

    errors = []
    monkeypatch.setattr(
        "zer0share.sync._jobs.logger.error",
        lambda msg, *a, **k: errors.append(str(msg)),
    )
    job = DailySyncJob(table_name=SPEC.name, spec=SPEC,
                       fetch=lambda d: _df(d, 0), store=store, write_empty=False)
    job.run(rt, start_date=None, end_date=None)

    assert meta.get_last_date(SPEC.name) == "20240102", "游标不得推进"
    assert any("零进度" in e for e in errors), f"应 ERROR 报零进度, 实得 {errors}"
    assert rt.notifier.send.called
    sent = " ".join(str(c.args[0]) for c in rt.notifier.send.call_args_list)
    assert "零进度" in sent
    assert meta.query_zero_progress(SPEC.name) == 1


def test_zero_progress_streak_accumulates_across_runs(tmp_path):
    """跨轮持久: 第二轮必须是 streak=2, 不能每轮从 1 重新数。"""
    rt, meta = _runtime(tmp_path)
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    store.write("20240102", _df("20240102"))
    meta.update_last_date(SPEC.name, "20240102")
    job = DailySyncJob(table_name=SPEC.name, spec=SPEC,
                       fetch=lambda d: _df(d, 0), store=store, write_empty=False)
    job.run(rt)
    job.run(rt)
    assert meta.query_zero_progress(SPEC.name) == 2

    # 换一个 MetaStore 实例 (模拟下一晚新进程) 仍要累加。
    meta.close()
    rt2, meta2 = _runtime(tmp_path)
    job2 = DailySyncJob(table_name=SPEC.name, spec=SPEC,
                        fetch=lambda d: _df(d, 0), store=store, write_empty=False)
    job2.run(rt2)
    assert meta2.query_zero_progress(SPEC.name) == 3


def test_converged_state_is_not_zero_progress(tmp_path, monkeypatch):
    """收敛态 (全 skip, 无未落盘日) 也是 success=0 —— 绝不能报成零进度。"""
    rt, meta = _runtime(tmp_path)
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    for d in ("20240102", "20240103", "20240104", "20240105"):
        store.write(d, _df(d))
    meta.update_last_date(SPEC.name, "20240105")

    errors = []
    monkeypatch.setattr(
        "zer0share.sync._jobs.logger.error",
        lambda msg, *a, **k: errors.append(str(msg)),
    )
    job = DailySyncJob(table_name=SPEC.name, spec=SPEC,
                       fetch=lambda d: _df(d), store=store, write_empty=False)
    job.run(rt)
    assert not any("零进度" in e for e in errors)
    assert meta.query_zero_progress(SPEC.name) == 0


def test_progress_clears_streak(tmp_path):
    """一旦有真实进展, streak 必须清零 (否则偶发单轮会被历史污染成假告警)。"""
    rt, meta = _runtime(tmp_path)
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    store.write("20240102", _df("20240102"))
    meta.update_last_date(SPEC.name, "20240102")
    assert meta.bump_zero_progress(SPEC.name) == 1
    assert meta.bump_zero_progress(SPEC.name) == 2

    job = DailySyncJob(table_name=SPEC.name, spec=SPEC,
                       fetch=lambda d: _df(d), store=store, write_empty=False)
    job.run(rt)
    assert meta.get_last_date(SPEC.name) == "20240105"
    assert meta.query_zero_progress(SPEC.name) == 0
