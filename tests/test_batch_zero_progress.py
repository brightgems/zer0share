"""BatchSyncJob 的零进度告警 (2026-11-15)。

t189 只给 DailySyncJob 加了"整轮 success=0 + 游标不动 + 仍无落盘日 -> ERROR"
的判据。BatchSyncJob 完全没覆盖, 而它才是 shibor/margin_detail/hk_hold 这些
按日批量表的通道 —— shibor 正是从这条路静默停更 9 个交易日: 每晚只有一行
`shibor 无新数据: 9/9 天接口报错: invalid_params x7` 的 WARNING, 零 ERROR。

判据: 取数整轮无产出 (df 为 None/空) **且** 游标原地未动 -> 累加 streak 并升 ERROR。
有产出时清零, 避免"上游按节奏未出数"的正常轮次被误报成故障。
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from zer0share.catalog import SHIBOR_SPEC
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync import SyncRuntime
from zer0share.sync._batch import BatchSyncJob
from zer0share.trading_calendar import TradingCalendar


def _runtime(tmp_path, days):
    meta = MetaStore(tmp_path / "meta.duckdb")
    cal_dir = tmp_path / "stock" / "trade_cal" / "exchange=SSE"
    cal_dir.mkdir(parents=True, exist_ok=True)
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


def _job(tmp_path, rt, side_effect):
    store = DailyPartitionStore(tmp_path / "shibor")
    pro = MagicMock()
    pro.shibor.side_effect = side_effect
    return BatchSyncJob(table_name="shibor", spec=SHIBOR_SPEC, pro=pro,
                        store=store, kind="date", api_name="shibor",
                        date_col="date")


def test_batch_zero_progress_bumps_streak(tmp_path):
    """整轮无产出 + 游标不动 -> streak 递增 (跨轮持久)。"""
    days = ["20240102", "20240103"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("shibor", "20231229")

    job = _job(tmp_path, rt, side_effect=Exception("[invalid_params] 参数不合法"))
    job.run(rt)                       # _fetch_dates 内部捕获异常 -> df None
    assert meta.query_zero_progress("shibor") == 1

    job.run(rt)
    assert meta.query_zero_progress("shibor") == 2, "连续零进度必须累加"
    assert meta.get_last_date("shibor") == "20231229", "零进度时游标不能动"
    meta.close()


def test_batch_progress_clears_streak(tmp_path):
    """一旦有落盘就清零, 不许把正常轮次报成故障。"""
    days = ["20240102", "20240103"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("shibor", "20231229")

    _job(tmp_path, rt, side_effect=Exception("[invalid_params]")).run(rt)
    assert meta.query_zero_progress("shibor") == 1

    pro_df = pd.DataFrame({"date": ["20240102", "20240103"], "on": [1.5, 1.6]})
    _job(tmp_path, rt, side_effect=lambda **kw: pro_df).run(rt)
    assert meta.query_zero_progress("shibor") == 0, "有产出必须清零 streak"
    meta.close()
