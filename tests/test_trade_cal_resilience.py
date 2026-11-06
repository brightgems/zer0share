"""t119: trade_cal 单交易所失败拖垮整表 + 单次区间超限。

真根因证据 (2026-11-06 16:34 sync 日志):
  trade_cal GFEX 19900101~20261231 -> [date_range_too_large]
  "历史区间超过单次安全范围，请按日期分段"
后果: TradeCalSyncJob 的 for 循环被整体中断:
  - GFEX 是 ALL_EXCHANGES 第 8 个 -> 每轮必炸
  - 炸点之后的 calendar.load_from_parquet / update_last_date 一次都没执行
  - GFEX 本地 0 行 -> start 永远 19900101 -> 每轮重新要求 37 年区间 -> 无限重演
实测端点上限: GFEX 20260101~20261231 -> 365 行 OK; 20250101~20261231 -> 拒绝。
"""
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

from zer0share import dateutil
from zer0share.storage import MetaStore, read_trade_cal
from zer0share.sync import SyncRuntime
from zer0share.sync.calendar import ALL_EXCHANGES, TradeCalSyncJob
from zer0share.trading_calendar import TradingCalendar


def _cal_df(exchange: str, days=("20240102", "20240103")) -> pd.DataFrame:
    return pd.DataFrame({
        "exchange": [exchange] * len(days),
        "cal_date": list(days),
        "is_open": [True] * len(days),
        "pretrade_date": ["20231229"] * len(days),
    })


def _runtime(tmp_path) -> SyncRuntime:
    meta = MetaStore(tmp_path / "meta.duckdb")
    cal = TradingCalendar(meta, today_fn=lambda: "20240105")
    return SyncRuntime(calendar=cal, notifier=MagicMock(), meta=meta)


# ---------------------------------------------------------------- 纯函数

def test_year_ranges_splits_by_calendar_year():
    got = dateutil.year_ranges("20230115", "20250310")
    assert got == [("20230115", "20231231"),
                   ("20240101", "20241231"),
                   ("20250101", "20250310")]


def test_year_ranges_single_year_is_one_segment():
    assert dateutil.year_ranges("20240101", "20241231") == [("20240101", "20241231")]


def test_year_ranges_covers_without_gap_or_overlap():
    segs = dateutil.year_ranges("19900101", "20261231")
    assert segs[0][0] == "19900101" and segs[-1][1] == "20261231"
    for (a1, b1), (a2, b2) in zip(segs, segs[1:]):
        assert dateutil.add_days(b1, 1) == a2


# ---------------------------------------------------------------- job 级

def test_one_exchange_failure_does_not_block_others(tmp_path):
    """单交易所失败: 其余 7 个必须照常写入, meta 必须推进, 最后才统一抛。"""
    rt = _runtime(tmp_path)

    def fetch(exchange, start, end):
        if exchange == "GFEX":
            raise RuntimeError("[date_range_too_large]")
        return _cal_df(exchange)

    job = TradeCalSyncJob(fetch=fetch, data_dir=tmp_path)
    with pytest.raises(RuntimeError) as ei:
        job.run(rt)
    assert "GFEX" in str(ei.value)

    for ex in ALL_EXCHANGES:
        p = tmp_path / "stock" / "trade_cal" / f"exchange={ex}" / "data.parquet"
        if ex == "GFEX":
            assert not p.exists(), "失败交易所不应留下空文件冒充已覆盖"
        else:
            assert p.exists(), f"{ex} 被 GFEX 失败拖死了"
    assert rt.meta.get_last_date("trade_cal") == "20240103"
    assert rt.notifier.send.called


def test_failed_exchange_contributes_old_max_to_cursor(tmp_path):
    """失败交易所有旧数据: 用旧 max 参与 min(), 不让游标越过它的真实覆盖。"""
    rt = _runtime(tmp_path)
    d = tmp_path / "stock" / "trade_cal" / "exchange=GFEX"
    d.mkdir(parents=True, exist_ok=True)
    old = _cal_df("GFEX", days=("20240102",))
    import pyarrow as pa
    import pyarrow.parquet as pq
    pq.write_table(pa.Table.from_pandas(old, preserve_index=False), d / "data.parquet")

    def fetch(exchange, start, end):
        if exchange == "GFEX":
            raise RuntimeError("boom")
        return _cal_df(exchange, days=("20240102", "20240103"))

    job = TradeCalSyncJob(fetch=fetch, data_dir=tmp_path)
    with pytest.raises(RuntimeError):
        job.run(rt)
    # 其余交易所到 20240103, GFEX 只到 20240102 -> 聚合键取 min
    assert rt.meta.get_last_date("trade_cal") == "20240102"


def test_all_fail_still_sends_one_alert(tmp_path):
    rt = _runtime(tmp_path)

    def fetch(exchange, start, end):
        raise RuntimeError("API error")

    job = TradeCalSyncJob(fetch=fetch, data_dir=tmp_path)
    with pytest.raises(RuntimeError):
        job.run(rt)
    rt.notifier.send.assert_called_once()
    assert rt.meta.get_last_date("trade_cal") is None