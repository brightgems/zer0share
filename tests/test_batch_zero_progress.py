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

from zer0share.catalog import SHIBOR_SPEC, WEEKLY_SPEC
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


# ---------------------------------------------------------------- cadence 发布延迟
# 2026-11-21: weekly 只在周五有分区, 上游周五当晚不一定发布 (实测 11-20 17:08
# 取空, 次日下午直取 5651 行)。宽限窗口内零产出不该判失败 —— 否则
# sync_zer0share.sh 每周五 exit 1, 把"还没发布"报成"同步坏了"。


def _weekly_job(tmp_path, rt):
    store = DailyPartitionStore(tmp_path / "weekly")
    pro = MagicMock()
    pro.weekly.return_value = pd.DataFrame()      # 上游未发布 -> 干净返空
    return BatchSyncJob(table_name="weekly", spec=WEEKLY_SPEC, pro=pro,
                        store=store, kind="date", api_name="weekly",
                        date_col="trade_date", cadence="week")


def test_cadence_zero_progress_within_grace_is_not_failure(tmp_path):
    """周五当晚零产出 (宽限 3 天内) -> 不累 streak、游标不动、不抛异常。"""
    days = ["20261119", "20261120", "20261123"]   # 周五 + 下周一 (今日)
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("weekly", "20261113")

    _weekly_job(tmp_path, rt).run(rt)             # 不应抛异常

    assert meta.query_zero_progress("weekly") == 0, "宽限内不许累 streak"
    assert rt.notifier.send.call_count == 0, "预期形态不该推告警"
    assert meta.get_last_date("weekly") == "20261113", "未落盘时游标不能动"
    meta.close()


def test_cadence_zero_progress_past_grace_is_failure(tmp_path):
    """越过宽限 (周五 + 4 天) 仍零产出 -> 回到故障判据, streak 递增。"""
    days = ["20261119", "20261120", "20261124", "20261125", "20261126"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("weekly", "20261113")

    _weekly_job(tmp_path, rt).run(rt)

    assert meta.query_zero_progress("weekly") == 1, "越过宽限必须按故障计数"
    assert meta.get_last_date("weekly") == "20261113"
    meta.close()


def test_fin_stock_end_date_dormant_no_streak(tmp_path):
    """财报 stock×end_date 表: 非披露季窗口内无季末 -> 0 行是驻留, 不 bump。

    2026-12-13 体检: income/balancesheet/cashflow 全量重拉 1373 只, 上游最新
    报告期仍 20260930 (非披露季), 此前每晚误报零进度三连败。
    """
    from zer0share.catalog import INCOME_SPEC
    days = ["20261210", "20261211"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("income", "20260930")   # 游标=最新报告期

    pro = MagicMock()
    pro.income.return_value = pd.DataFrame()      # 整轮 0 行
    store = DailyPartitionStore(tmp_path / "stock" / "income")
    job = BatchSyncJob(table_name="income", spec=INCOME_SPEC, pro=pro,
                       store=store, kind="stock", api_name="income",
                       date_col="end_date", codes=["000001.SZ"])
    job.run(rt)
    assert meta.query_zero_progress("income") == 0
    # 游标钳到窗口起点-1 = 20260930 (不越过未落盘报告期)
    assert meta.get_last_date("income") == "20260930"


def test_fin_stock_end_date_in_quarter_window_still_bumps(tmp_path):
    """窗口内有季末 (真该有新报告期) 时, 0 行仍按故障 bump — 降噪不能吞真故障。"""
    from zer0share.catalog import INCOME_SPEC
    days = ["20261008", "20261009"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("income", "20260930")   # 窗口 1001~1009 含 Q4? 不含季末
    # 用 20261231 之后的窗口才有季末? quarter_ends 只看 3/6/9/12 月末:
    # 游标 20260630 -> 窗口 0701~1009 含 20260930 季末
    meta.update_last_date("income", "20260630")

    pro = MagicMock()
    pro.income.return_value = pd.DataFrame()
    store = DailyPartitionStore(tmp_path / "stock" / "income")
    job = BatchSyncJob(table_name="income", spec=INCOME_SPEC, pro=pro,
                       store=store, kind="stock", api_name="income",
                       date_col="end_date", codes=["000001.SZ"])
    job.run(rt)
    assert meta.query_zero_progress("income") == 1
