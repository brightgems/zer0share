"""游标语义: 只跨过磁盘上真落盘的日子 (2026-11-03 全表审计驱动)。

缺陷: DailySyncJob / CalendarDateSyncJob / BatchSyncJob 三处都无条件
`update_last_date(max(days))`, 而 days 里包含**取数失败或上游尚未出数**的日子 ——
那些日子没落盘分区, 游标却越过去了, 下轮 `start = last + 1` 再也不会回头补。

实测后果 (2026-11-03): 27 张表的 sync_meta 游标都比磁盘 max 新:
  daily_kline    cursor=20261102 / diskmax=20261030
  daily_basic    cursor=20261102 / diskmax=20261030
  fund_daily     cursor=20261102 / diskmax=20261030
  fut_daily      cursor=20261102 / diskmax=20261030
  hk_hold        cursor=20261028 / diskmax=20261027 (单表 6 个交易日空洞)
全部"零报错 + exit 0"。上游实测都有数 (daily 20261102 返 5571 行) —— 纯本地丢。
"""
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.trading_calendar import TradingCalendar
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import (
    CalendarDateSyncJob,
    DailySyncJob,
    advance_frontier,
    _max_partition_date,
)
from zer0share.catalog import DAILY_KLINE_SPEC
from zer0share.query.repository import DailyTableSpec
import pyarrow as pa
import pyarrow.parquet as pq


def _write_trade_cal_fixture(data_dir, exchange, df):
    cal_dir = data_dir / "stock" / "trade_cal" / f"exchange={exchange}"
    cal_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), cal_dir / "data.parquet")


def _make_runtime(tmp_path, today="20240104"):
    meta = MetaStore(tmp_path / "meta.duckdb")
    cal_df = pd.DataFrame({
        "exchange": ["SSE"] * 4,
        "cal_date": ["20240102", "20240103", "20240104", "20240105"],
        "is_open": [True, True, True, True],
        "pretrade_date": ["20231229", "20240102", "20240103", "20240104"],
    })
    _write_trade_cal_fixture(tmp_path, "SSE", cal_df)
    cal = TradingCalendar(meta, today_fn=lambda: today)
    cal.load_from_parquet(tmp_path, ["SSE"])
    meta.update_last_date("trade_cal", "20240105")
    return SyncRuntime(calendar=cal, notifier=MagicMock(), meta=meta), meta


# ---------------------------------------------------------------- 纯函数

def test_advance_frontier_stops_at_first_hole(tmp_path):
    """缺分区的那天必须卡住游标 —— 后面即使有分区也不能推过。"""
    store = DailyPartitionStore(tmp_path / "t")
    for d in ("20240102", "20240103", "20240105"):
        store.write(d, pd.DataFrame({"ts_code": ["000001.SZ"]}))

    # 20240104 无分区 -> 游标停在 20240103
    assert advance_frontier(store, "20240101",
                            ["20240102", "20240103", "20240104", "20240105"]) == "20240103"


def test_advance_frontier_all_present_moves_to_max(tmp_path):
    store = DailyPartitionStore(tmp_path / "t")
    for d in ("20240102", "20240103", "20240104"):
        store.write(d, pd.DataFrame({"ts_code": ["000001.SZ"]}))
    assert advance_frontier(store, None,
                            ["20240102", "20240103", "20240104"]) == "20240104"


def test_advance_frontier_rewinds_cursor_ahead_of_disk(tmp_path):
    """存量坏状态: 游标(20240105) > 磁盘 max(20240103) 必须回退。

    这是本缺陷留下的现实形态 (daily_kline cursor=20261102 / diskmax=20261030),
    只向前推的实现在这种状态下永远修不回来。
    """
    store = DailyPartitionStore(tmp_path / "t")
    for d in ("20240102", "20240103"):
        store.write(d, pd.DataFrame({"ts_code": ["000001.SZ"]}))
    assert advance_frontier(store, "20240105", []) == "20240103"


def test_advance_frontier_never_rewinds_missing_disk(tmp_path):
    """空目录: 无磁盘真值可回退, 保持原游标 (不能凭空清成 None 引发全历史重拉)。"""
    store = DailyPartitionStore(tmp_path / "empty")
    assert advance_frontier(store, "20240105", []) == "20240105"


def test_max_partition_date_on_empty_dir(tmp_path):
    assert _max_partition_date(DailyPartitionStore(tmp_path / "none")) is None


# ---------------------------------------------------------------- DailySyncJob

def test_daily_sync_job_cursor_not_advanced_past_empty_day(tmp_path):
    """上游对 20240104 返空 (尚未出数) -> 游标必须停在 20240103。

    旧行为: 游标推到 20240104, 20240104 永不再补 -> 静默空洞。
    """
    rt, meta = _make_runtime(tmp_path, today="20240104")
    store = DailyPartitionStore(tmp_path / "daily_kline")
    meta.update_last_date("daily_kline", "20240101")

    published = {"20240102", "20240103"}   # 20240104 上游尚未出数 -> 返空

    def fetch(d):
        if d not in published:
            return pd.DataFrame()
        return pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": [d]})

    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)
    with patch("zer0share.sync._jobs.time"):
        job.run(rt)

    assert meta.get_last_date("daily_kline") == "20240103"
    assert not store.exists("20240104")

    # 上游出数后, 下一轮必须从 20240104 重来并补上 (旧实现会永远跳过它)
    published.add("20240104")
    with patch("zer0share.sync._jobs.time"):
        job.run(rt)
    assert store.exists("20240104")
    assert meta.get_last_date("daily_kline") == "20240104"
    meta.close()


def test_daily_sync_job_heals_cursor_ahead_of_disk(tmp_path):
    """坏状态自愈: 游标在 20240104 但磁盘只到 20240103 -> 回退并补齐。"""
    rt, meta = _make_runtime(tmp_path, today="20240104")
    store = DailyPartitionStore(tmp_path / "daily_kline")
    store.write("20240102", pd.DataFrame({"ts_code": ["000001.SZ"]}))
    store.write("20240103", pd.DataFrame({"ts_code": ["000001.SZ"]}))
    meta.update_last_date("daily_kline", "20240104")   # 越过了没落盘的 20240104

    fetch = MagicMock(return_value=pd.DataFrame({"ts_code": ["000001.SZ"]}))
    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)
    with patch("zer0share.sync._jobs.time"):
        job.run(rt)

    assert fetch.called, "回退后必须重新请求 20240104"
    assert store.exists("20240104")
    meta.close()


def test_daily_sync_job_cursor_unchanged_when_nothing_written(tmp_path):
    """全空下一天: 游标不动 (不得凭空前进)。"""
    rt, meta = _make_runtime(tmp_path, today="20240104")
    store = DailyPartitionStore(tmp_path / "daily_kline")
    meta.update_last_date("daily_kline", "20240102")
    fetch = MagicMock(return_value=pd.DataFrame())
    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)
    with patch("zer0share.sync._jobs.time"):
        job.run(rt)
    assert meta.get_last_date("daily_kline") == "20240102"
    meta.close()


# ------------------------------------------------- CalendarDateSyncJob

def test_calendar_date_job_cursor_not_advanced_past_empty_day(tmp_path):
    """公告日表同理: write_empty=False 时空日不落盘 -> 游标不得越过。"""
    rt, meta = _make_runtime(tmp_path, today="20240104")
    spec = DailyTableSpec(
        name="holder_trade", path_parts=("holder_trade",),
        columns=["ts_code", "ann_date"], parquet_pattern="date=*/data.parquet",
        sync_table="holder_trade", order_by="ts_code, ann_date",
        first_date="20240102",
    )
    store = DailyPartitionStore(tmp_path / "holder_trade")
    meta.update_last_date("holder_trade", "20240101")

    def fetch(d):
        return pd.DataFrame() if d == "20240104" else pd.DataFrame(
            {"ts_code": ["000001.SZ"], "ann_date": [d]})

    job = CalendarDateSyncJob(table_name="holder_trade", spec=spec, fetch=fetch,
                              store=store, write_empty=False)
    with patch("zer0share.sync._jobs.time"):
        job.run(rt)

    assert meta.get_last_date("holder_trade") == "20240103"
    meta.close()