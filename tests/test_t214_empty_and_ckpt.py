"""t214 两处零产出路径修复。

A. 按日引擎的"干净空响应"落权威空分区 (对齐 t189 daily 引擎)。
   实证: stk_managers 11-19 上游公告断档 3 天, 每天 exists 恒 False,
   16:00 轮"需补 3/11 天"反复重求并触发整轮零进度 ERROR。
B. 全量代码扫描零产出的早退出口补 clear_bulk_ckpt。
   实证: fina_indicator 11-19 16:35 扫完 5924 只 0 行, ckpt 冻结在
   5545/5924, 之后每轮"跳过前 5545 只" —— 头部代码的新公告永久丢失。
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from zer0share.catalog import INCOME_SPEC, SHIBOR_SPEC
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync import SyncRuntime
from zer0share.sync._batch import BatchSyncJob
from zer0share.sync._jobs import EMPTY_CONFIRM_ROUNDS
from zer0share.trading_calendar import TradingCalendar


def _runtime(tmp_path, days):
    meta = MetaStore(tmp_path / "meta.duckdb")
    cal_dir = tmp_path / "stock" / "trade_cal" / "exchange=SSE"
    cal_dir.mkdir(parents=True)
    df = pd.DataFrame({
        "exchange": ["SSE"] * len(days),
        "cal_date": days,
        "is_open": [True] * len(days),
        "pretrade_date": [days[0]] * len(days),
    })
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False),
                   cal_dir / "data.parquet")
    cal = TradingCalendar(meta, today_fn=lambda: days[-1])
    cal.load_from_parquet(tmp_path, ["SSE"])
    return SyncRuntime(calendar=cal, notifier=MagicMock(), meta=meta), meta


def _empty(**kw):
    return pd.DataFrame()


def test_clean_empty_lands_placeholder_after_confirm_rounds(tmp_path):
    """连续 EMPTY_CONFIRM_ROUNDS 轮干净空 -> 落空分区; 当天不落。"""
    days = ["20240102", "20240103"]  # today = 20240103
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("shibor", "20240101")
    store = DailyPartitionStore(tmp_path / "stock" / "shibor")
    pro = MagicMock()
    pro.shibor.side_effect = _empty
    job = BatchSyncJob(table_name="shibor", spec=SHIBOR_SPEC, pro=pro,
                       store=store, kind="date", api_name="shibor",
                       date_col="date", sleep=0)

    for i in range(EMPTY_CONFIRM_ROUNDS - 1):
        job.run(rt)
        assert not store.exists("20240102"), f"第{i + 1}轮未到确认数不能落盘"
        assert meta.empty_attempts("shibor", "20240102") == i + 1

    job.run(rt)
    assert store.exists("20240102"), "连续确认后必须落权威空分区"
    assert meta.empty_attempts("shibor", "20240102") == 0, "落盘后计数清零"
    assert not store.exists("20240103"), "当天上游可能未出数, 不得判死"
    meta.close()


def test_zero_row_full_sweep_clears_bulk_ckpt(tmp_path):
    """代码扫描整表跑完 0 行 -> ckpt 清零, 不许冻结续扫点。"""
    days = ["20240102", "20240103"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("income", "20240101")
    # 上轮截断留下的断点: 窗口内已扫完 1 只
    meta.set_bulk_ckpt("income", "20240102", "20240103", 1)
    assert meta.get_bulk_ckpt("income", "20240102", "20240103") == 1

    store = DailyPartitionStore(tmp_path / "stock" / "income")
    pro = MagicMock()
    pro.income.side_effect = _empty
    job = BatchSyncJob(table_name="income", spec=INCOME_SPEC, pro=pro,
                       store=store, kind="stock", api_name="income",
                       date_col="end_date", query_col="ann_date", sleep=0,
                       codes=["000001.SZ", "000002.SZ"])

    job.run(rt)
    assert job._truncated is False
    assert meta.get_bulk_ckpt("income", "20240102", "20240103") == 0, \
        "整表扫完结零必须清 ckpt (t214)"
    meta.close()
