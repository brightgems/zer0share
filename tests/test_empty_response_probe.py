"""t118: 空响应被写成"权威空分区" -> 永久固化 (与 t115 残页守卫互补)。

真根因证据 (2026-11-06 实测, 同 token 同端点 A/B):
  block_trade  date=20261102 磁盘 0 行 | 直取 86 行
               date=20261103 磁盘 0 行 | 直取 81 行
               date=20261104 磁盘 0 行 | 直取 122 行
               date=20261106 磁盘 0 行 | 直取 49 行
  stock_st     date=20261106 磁盘 0 行 | 直取 197 只
  suspend_d    date=20261106 磁盘 0 行 | 直取 6 行
               (另 0814/17/18/20/21 五个历史日同形态)
原实现 write_empty=True 的表把空响应直接写成权威空分区, store.exists() 让此后
每轮整表跳过该日 -> 永久丢失, 零报错。t115 的残页守卫第一行 `df.empty -> None`
恰好放过这一形态。
"""
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

from zer0share.catalog import DAILY_KLINE_SPEC
from zer0share.query.repository import DailyTableSpec
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync import SyncRuntime, _jobs
from zer0share.sync._jobs import DailySyncJob
from zer0share.trading_calendar import TradingCalendar
import pyarrow as pa
import pyarrow.parquet as pq


SPEC = DailyTableSpec(
    name="probe_tbl", first_date="20240101",
    columns=["ts_code", "trade_date"],
    path_parts=("stock", "probe_tbl"),
    parquet_pattern="date=*/data.parquet",
    sync_table="probe_tbl",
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


def _mk(tmp_path, fetch, write_empty=True):
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    job = DailySyncJob(table_name=SPEC.name, spec=SPEC, fetch=fetch,
                       store=store, write_empty=write_empty)
    return job, store


def _df(day, n=3):
    return pd.DataFrame({"ts_code": [f"{i:06d}.SZ" for i in range(n)],
                         "trade_date": [day] * n})


def test_empty_response_not_written_first_round(tmp_path):
    """首轮空响应: 不得落盘空分区, 游标不得推进 (原行为直接写空分区 -> 永久跳过)。"""
    rt, meta = _runtime(tmp_path)
    job, store = _mk(tmp_path, lambda d: _df(d, 0))
    job.run(rt, start_date="20240102", end_date="20240105")

    for d in ("20240102", "20240103", "20240104", "20240105"):
        assert not store.exists(d), f"{d} 不应落空分区"
    assert meta.get_last_date(SPEC.name) is None


def test_empty_confirmed_after_n_rounds(tmp_path):
    """连续 EMPTY_CONFIRM_ROUNDS 轮都空 -> 接受为真无数据 (否则该日永远卡住游标)。"""
    rt, meta = _runtime(tmp_path)
    job, store = _mk(tmp_path, lambda d: _df(d, 0))
    assert _jobs.EMPTY_CONFIRM_ROUNDS == 2  # 口径前提
    job.run(rt, start_date="20240105", end_date="20240105")
    assert not store.exists("20240105")
    job.run(rt, start_date="20240105", end_date="20240105")
    assert store.exists("20240105")
    assert store.read("20240105").empty


def test_real_data_clears_probe(tmp_path):
    """空 -> 真数据: 计数清零, 之后再来一次空仍不算确认。"""
    rt, meta = _runtime(tmp_path)
    state = {"n": 0}

    def fetch(d):
        state["n"] += 1
        return _df(d, 0) if state["n"] == 1 else _df(d, 3)

    job, store = _mk(tmp_path, fetch)
    job.run(rt, start_date="20240105", end_date="20240105")
    assert not store.exists("20240105")
    job.run(rt, start_date="20240105", end_date="20240105")
    assert len(store.read("20240105")) == 3
    assert meta.empty_attempts(SPEC.name, "20240105") == 0
    job.run(rt, start_date="20240105", end_date="20240105")  # 已存在 -> skipped
    assert len(store.read("20240105")) == 3


def test_truncated_response_not_written_as_empty(tmp_path):
    """残页 (有数据但残缺) 绝不能被降级写成空分区。

    参照需 >= TRUNC_REF_FLOOR 才判比例, 这里先造 600 只的参照分区。
    """
    rt, meta = _runtime(tmp_path)
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    ref = pd.DataFrame({"ts_code": [f"{i:04d}.SZ" for i in range(600)],
                        "trade_date": ["20240102"] * 600})
    store.write("20240102", ref)
    job = DailySyncJob(table_name=SPEC.name, spec=SPEC,
                       fetch=lambda d: _df(d, 2), store=store, write_empty=True)
    rt.meta.update_last_date(SPEC.name, "20240102")
    job.run(rt, start_date="20240103", end_date="20240103")

    assert not store.exists("20240103"), "残页后不得写空分区 (会被当成真无数据永久跳过)"
    assert meta.empty_attempts(SPEC.name, "20240103") == 0


def test_probe_counter_survives_restart(tmp_path):
    """计数必须落 disk: 每轮是新 MetaStore 实例也要累加, 否则永远不确认。"""
    rt, meta = _runtime(tmp_path)
    job, store = _mk(tmp_path, lambda d: _df(d, 0))
    job.run(rt, start_date="20240105", end_date="20240105")
    meta.close()

    rt2, meta2 = _runtime(tmp_path)
    job2, store2 = _mk(tmp_path, lambda d: _df(d, 0))
    assert meta2.empty_attempts(SPEC.name, "20240105") == 1
    job2.run(rt2, start_date="20240105", end_date="20240105")
    assert store2.exists("20240105")


def test_partition_write_is_atomic(tmp_path):
    """write() 必须 tmp+replace: 中断不留半截 parquet 被 exists() 永久认账。"""
    store = DailyPartitionStore(tmp_path / "t", strict_dates=True)
    store.write("20240102", _df("20240102", 3))
    part = tmp_path / "t" / "date=20240102"
    assert (part / "data.parquet").exists()
    assert not list(part.glob("data.parquet.tmp")), "写完不得残留 .tmp"