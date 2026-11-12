"""t115: 残页守卫 —— 上游返回半页数据时不得落盘、不得推游标。

真根因证据 (2026-11-06 实测):
  adj_factor 20261103 分区 3 行 (正常 5582)、20261104 分区 6 行;
  daily_kline 20261104 分区 5000 行 (正常 5572, 满页即截断)。
两者都曾落盘并被 store.exists() 永久跳过。
"""
from pathlib import Path

import pandas as pd
import pytest

from zer0share.storage import DailyPartitionStore
from zer0share.sync import _jobs


def _store(tmp_path: Path) -> DailyPartitionStore:
    return DailyPartitionStore(tmp_path / "t", strict_dates=True)


def _write(store: DailyPartitionStore, day: str, n: int) -> None:
    df = pd.DataFrame({"ts_code": [f"{i:06d}.SZ" for i in range(n)],
                       "trade_date": [day] * n,
                       "adj_factor": [1.0] * n})
    store.write(day, df)


def _df(n: int, day: str = "20261106") -> pd.DataFrame:
    return pd.DataFrame({"ts_code": [f"{i:06d}.SZ" for i in range(n)],
                         "trade_date": [day] * n})


def test_truncated_response_rejected(tmp_path):
    """3 行 vs 参照 5582 行 -> 必须判残页。"""
    s = _store(tmp_path)
    _write(s, "20261102", 5580)
    _write(s, "20261103", 5582)
    why = _jobs._truncated_partition(s, _df(3))
    assert why is not None and "0.001" in why


def test_full_response_accepted(tmp_path):
    s = _store(tmp_path)
    _write(s, "20261103", 5582)
    assert _jobs._truncated_partition(s, _df(5572)) is None


def test_reference_uses_max_not_latest(tmp_path):
    """上一个分区本身就是残页时, 参照要取近 5 个的 max, 不能被带偏。

    最小分区在近 5 个里是 max -> 5572/5582 = 0.998 通过;
    若错误地只看"最近一日"(残页 6 行) 则 5572 >= 500 会走 ref<FLOOR 分支放行,
    断言点实际在下面: ref 必须 >= 5582, 否则 5572 会因 ref=6 被误判。
    """
    s = _store(tmp_path)
    _write(s, "20261102", 5570)
    _write(s, "20261103", 5582)
    _write(s, "20261104", 6)          # 残页已落盘 (复现历史脏状态)
    assert _jobs._truncated_partition(s, _df(5572)) is None
    assert _jobs._truncated_partition(s, _df(300)) is not None


def test_sparse_table_not_judged(tmp_path):
    """稀疏表 (suspend_d 7 行 / stock_st 40 行) 不适用比例判据 -> 不拦。"""
    s = _store(tmp_path)
    _write(s, "20261105", 7)
    assert _jobs._truncated_partition(s, _df(1)) is None


def test_no_ts_code_column_not_judged(tmp_path):
    s = _store(tmp_path)
    _write(s, "20261105", 100)
    df = pd.DataFrame({"index_code": ["399300.SZ"], "con_code": ["600519.SH"]})
    assert _jobs._truncated_partition(s, df) is None


def test_empty_df_not_judged(tmp_path):
    s = _store(tmp_path)
    assert _jobs._truncated_partition(s, pd.DataFrame()) is None
    assert _jobs._truncated_partition(s, None) is None


def test_partition_helpers(tmp_path):
    s = _store(tmp_path)
    _write(s, "20261102", 3)
    _write(s, "20261105", 5)
    (tmp_path / "t" / "date=20261106").mkdir(parents=True)  # 无 data.parquet
    assert s.partitions() == ["20261102", "20261105"]
    assert s.code_count("20261105") == 5
    assert s.code_count("20260999") is None


def test_coverage_env_override(tmp_path, monkeypatch):
    """阈值可调: 调到 0.5 后, 60% 覆盖的响应不再判残页。"""
    s = _store(tmp_path)
    _write(s, "20261103", 1000)
    monkeypatch.setattr(_jobs, "TRUNC_MIN_COVERAGE", 0.5)
    assert _jobs._truncated_partition(s, _df(600)) is None


# ------------------------------------------------- 回补历史的时间局部性 (t 2026-11-12)
def test_backfill_uses_contemporaneous_reference(tmp_path):
    """fut_settle 死锁回归: 回补 2017 年时不得拿 2026 年横截面当参照。

    实态: 磁盘 2017 年分区真实 ~297 只, 2026 年分区 898 只。原实现参照恒取
    磁盘最后 5 个 -> 297/898=0.33 误判残页 -> 游标永远卡 2017 (上游直取
    20170613 确为 297 行)。传 trade_date 后参照只看该日及之前。
    """
    s = _store(tmp_path)
    for d in ("20170601", "20170602", "20170605"):
        _write(s, d, 600)
    for d in ("20261110", "20261111"):
        _write(s, d, 898)
    # 2017 年的真实响应 (598 只): 参照 = 2017 年分区 (600) -> 不判
    assert _jobs._truncated_partition(s, _df(598, "20170613"), "20170613") is None
    # 同时代真残页 (100 只 vs 参照 600) 仍须拦截
    assert _jobs._truncated_partition(s, _df(100, "20170613"), "20170613") is not None
    # 不传 trade_date 保持旧行为 (参照 = 磁盘最后 5 个 = 898) —— 兼容既有调用
    assert _jobs._truncated_partition(s, _df(598)) is not None



# ---------------------------------------------------------------- job 级端到端
def _runtime(tmp_path, today: str = "20261104"):
    """最小 SyncRuntime: 交易日历 fixture + MetaStore。"""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from zer0share.catalog import DAILY_KLINE_SPEC
    from zer0share.storage import MetaStore
    from zer0share.trading_calendar import TradingCalendar
    from zer0share.sync import SyncRuntime
    from unittest.mock import MagicMock

    meta = MetaStore(tmp_path / "meta.duckdb")
    cal_df = pd.DataFrame({
        "exchange": ["SSE", "SSE"],
        "cal_date": ["20261103", "20261104"],
        "is_open": [True, True],
        "pretrade_date": ["20261102", "20261103"],
    })
    cal_dir = tmp_path / "stock" / "trade_cal" / "exchange=SSE"
    cal_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(cal_df, preserve_index=False), cal_dir / "data.parquet")
    cal = TradingCalendar(meta, today_fn=lambda: today)
    cal.load_from_parquet(tmp_path, ["SSE"])
    meta.update_last_date("trade_cal", "20261104")
    rt = SyncRuntime(calendar=cal, notifier=MagicMock(), meta=meta)
    return rt, meta, DAILY_KLINE_SPEC


def test_job_rejects_truncated_and_keeps_cursor(tmp_path, monkeypatch):
    """上游回 3 行残片: 不落盘, 游标停在上一日 (不进 20261104)。"""
    from zer0share.sync._jobs import DailySyncJob

    rt, meta, spec = _runtime(tmp_path)
    store = DailyPartitionStore(tmp_path / "stock" / "daily_kline", strict_dates=True)
    _write(store, "20261102", 5582)      # 参照: 稠密表
    meta.update_last_date("daily_kline", "20261102")

    fetch = lambda d: _df(3, d)          # 每日本应 5572 行, 只回 3 行
    job = DailySyncJob(table_name="daily_kline", spec=spec, fetch=fetch, store=store)
    job.run(rt, start_date="20261103", end_date="20261104")

    assert not store.exists("20261103"), "残页分区不得落盘"
    assert not store.exists("20261104"), "残页分区不得落盘"
    assert meta.get_last_date("daily_kline") == "20261102", "游标不得前进"
    meta.close()


def test_job_accepts_full_response(tmp_path):
    """正常 5572 行 -> 落盘 + 游标推进 (守卫不能误杀)。"""
    from zer0share.sync._jobs import DailySyncJob

    rt, meta, spec = _runtime(tmp_path)
    store = DailyPartitionStore(tmp_path / "stock" / "daily_kline", strict_dates=True)
    _write(store, "20261102", 5582)
    meta.update_last_date("daily_kline", "20261102")

    fetch = lambda d: _df(5572, d)
    job = DailySyncJob(table_name="daily_kline", spec=spec, fetch=fetch, store=store)
    job.run(rt, start_date="20261103", end_date="20261104")

    assert store.exists("20261103") and store.exists("20261104")
    assert meta.get_last_date("daily_kline") == "20261104"
    meta.close()