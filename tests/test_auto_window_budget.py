"""自动模式推进预算 + 连续空天中止 (2026-11-04 实测驱动)。

缺陷 (2026-11-03 16:00 生产轮, 实测 7.6h 未完成):
  游标修复 (reconcile_cursor/advance_frontier) 让"游标卡在第一个空洞"成为常态。
  但随后 sw_daily 从 20181225 每晚重扫到 today (6501 天, 其中 3581 天缺分区),
  上游对这段区间大面积 upstream_pool_exhausted, 逐日重试 5/15/45s ->
  单表 7.6h, 把同批次另外 26 张批量表全挤死 (一秒没跑)。

两条约束缺一不可:
  1. plan_auto_window: 自动模式单轮只推进 MAX_AUTO_DAYS_PER_RUN 天, 游标单调
     前进, 若干轮收敛; 显式 --start-date 回补不受限 (那是人工定好的区间)。
  2. 连续空/失败到 MAX_CONSECUTIVE_FAILURES 就中止本轮 —— 上游整体不可用时
     逐日空转没有任何信息增益。
"""
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from zer0share.catalog import DAILY_KLINE_SPEC
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.trading_calendar import TradingCalendar
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import (
    DailySyncJob,
    MAX_CONSECUTIVE_FAILURES,
    plan_auto_window,
)

import pyarrow as pa
import pyarrow.parquet as pq


def _make_runtime(tmp_path, days):
    meta = MetaStore(tmp_path / "meta.duckdb")
    cal_dir = tmp_path / "stock" / "trade_cal" / "exchange=SSE"
    cal_dir.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame({
        "exchange": ["SSE"] * len(days),
        "cal_date": days,
        "is_open": [True] * len(days),
        "pretrade_date": [days[0]] * len(days),
    })
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), cal_dir / "data.parquet")
    cal = TradingCalendar(meta, today_fn=lambda: days[-1])
    cal.load_from_parquet(tmp_path, ["SSE"])
    meta.update_last_date("trade_cal", days[-1])
    return SyncRuntime(calendar=cal, notifier=MagicMock(), meta=meta), meta


# ------------------------------------------------------------- plan_auto_window

def test_plan_auto_window_truncates_in_auto_mode():
    days = [f"202401{d:02d}" for d in range(1, 31)]
    assert len(plan_auto_window(days, auto=True, budget=10)) == 10
    assert plan_auto_window(days, auto=True, budget=10)[0] == days[0]


def test_plan_auto_window_untouched_for_explicit_range():
    """显式 --start-date 回补是人工定好的区间, 不能被预算截断。"""
    days = [f"202401{d:02d}" for d in range(1, 31)]
    assert plan_auto_window(days, auto=False, budget=10) == days


def test_plan_auto_window_no_truncation_when_under_budget():
    days = ["20240102", "20240103"]
    assert plan_auto_window(days, auto=True, budget=10) == days


def test_plan_auto_window_budget_none_disables():
    days = [f"202401{d:02d}" for d in range(1, 31)]
    assert plan_auto_window(days, auto=True, budget=None) == days


# ------------------------------------------------- DailySyncJob 中止 + 收敛

def test_daily_sync_job_aborts_after_consecutive_empty_days(tmp_path):
    """上游整体不可用: 连续空到阈值即中止, 不空转整个历史。"""
    days = [f"202401{d:02d}" for d in range(2, 31)]     # 29 个交易日
    rt, meta = _make_runtime(tmp_path, days)
    store = DailyPartitionStore(tmp_path / "daily_kline")
    meta.update_last_date("daily_kline", "20240101")

    fetch = MagicMock(return_value=pd.DataFrame())      # 全部返空
    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)
    with patch("zer0share.sync._jobs.time"), \
         patch("zer0share.sync._jobs.MAX_CONSECUTIVE_FAILURES", 5), \
         patch("zer0share.sync._jobs.MAX_AUTO_DAYS_PER_RUN", None):
        job.run(rt)

    # 只在阈值内调用, 不是全部 29 天
    assert fetch.call_count == 5, f"应连续 5 天空后中止, 实际调用 {fetch.call_count}"
    meta.close()


def test_daily_sync_job_advances_window_across_runs(tmp_path):
    """单轮预算截断后, 下一轮从游标继续 —— 多轮收敛到最新, 不重扫已落盘段。"""
    days = [f"202401{d:02d}" for d in range(2, 13)]     # 11 个交易日
    rt, meta = _make_runtime(tmp_path, days)
    store = DailyPartitionStore(tmp_path / "daily_kline")
    meta.update_last_date("daily_kline", "20240101")

    fetch = MagicMock(side_effect=lambda d: pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": [d]}))
    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)

    with patch("zer0share.sync._jobs.time"), \
         patch("zer0share.sync._jobs.MAX_AUTO_DAYS_PER_RUN", 4):
        job.run(rt)
        first = meta.get_last_date("daily_kline")
        assert fetch.call_count == 4, "第一轮只推进预算内的 4 天"
        assert store.exists(first) and not store.exists(days[4])

        calls_before = fetch.call_count
        job.run(rt)
        assert fetch.call_count == calls_before + 4, "第二轮从游标续, 不重扫已落盘段"

        job.run(rt)
    assert meta.get_last_date("daily_kline") == days[-1]
    for d in days:
        assert store.exists(d)
    meta.close()


def test_daily_sync_job_explicit_range_not_budget_limited(tmp_path):
    """显式区间回补不受自动模式预算限制。"""
    days = [f"202401{d:02d}" for d in range(2, 13)]
    rt, meta = _make_runtime(tmp_path, days)
    store = DailyPartitionStore(tmp_path / "daily_kline")
    meta.update_last_date("daily_kline", "20240112")    # 游标已到最新

    fetch = MagicMock(side_effect=lambda d: pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": [d]}))
    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)
    with patch("zer0share.sync._jobs.time"), \
         patch("zer0share.sync._jobs.MAX_AUTO_DAYS_PER_RUN", 2):
        job.run(rt, start_date=days[0], end_date=days[-1])

    assert fetch.call_count == len(days), "显式区间必须全部处理"
    # 显式回补不得把在用游标拖回历史
    assert meta.get_last_date("daily_kline") == "20240112"
    meta.close()


def test_budget_counts_fetch_days_not_calendar_days(tmp_path):
    """已落盘的天不吃预算 (2026-11-15 fut_settle 实测)。

    缺陷: 游标停在 20190520, 磁盘历史分区其实已齐 (只缺最近 8 天)。预算按日历
    天数截断 250 天, 于是每轮全是 store.exists 命中 —— success=0 / skipped=250,
    连跑 8 轮才追上今天, 每轮 7s 白转还占整轮预算。预算应只限制**要打请求的
    天数**。
    """
    days = [f"202401{d:02d}" for d in range(2, 13)]     # 11 个交易日
    rt, meta = _make_runtime(tmp_path, days)
    store = DailyPartitionStore(tmp_path / "daily_kline")
    # 前 9 天已在盘, 只缺最后 2 天; 游标却停在最早那天之前
    for d in days[:9]:
        store.write(d, pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": [d]}))
    meta.update_last_date("daily_kline", "20240101")

    fetch = MagicMock(side_effect=lambda d: pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": [d]}))
    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)
    with patch("zer0share.sync._jobs.time"), \
         patch("zer0share.sync._jobs.MAX_AUTO_DAYS_PER_RUN", 4):
        job.run(rt)

    assert [c.args[0] for c in fetch.call_args_list] == days[9:], \
        "只该为真缺口打请求, 不重取已落盘天"
    assert meta.get_last_date("daily_kline") == days[-1], \
        "一轮就该追上磁盘前沿, 不该按日历天数分 8 轮"
    meta.close()


def test_all_covered_jumps_cursor_without_any_fetch(tmp_path):
    """区间全在盘时直接把游标推到 end, 不打任何请求。"""
    days = [f"202401{d:02d}" for d in range(2, 13)]
    rt, meta = _make_runtime(tmp_path, days)
    store = DailyPartitionStore(tmp_path / "daily_kline")
    for d in days:
        store.write(d, pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": [d]}))
    meta.update_last_date("daily_kline", "20240101")

    fetch = MagicMock()
    job = DailySyncJob(table_name="daily_kline", spec=DAILY_KLINE_SPEC,
                       fetch=fetch, store=store)
    job.run(rt)

    fetch.assert_not_called()
    assert meta.get_last_date("daily_kline") == days[-1]
    meta.close()