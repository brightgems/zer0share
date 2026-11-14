"""kind="window" 的两个硬约束 (2026-11-15 实测驱动)。

缺陷 1 — 区间上限: 上游对 start_date~end_date 有单次安全范围, 超了直接
  `[date_range_too_large] 历史区间超过单次安全范围, 请按日期分段`。
  实测 shibor 365 天 OK / 730 天被拒。原实现一次请求整段, 于是"游标停在很久
  以前"就永久报错。

缺陷 2 — 游标不前进: 原实现 `self._flush([df], [], rt)` 传空 days, 而窗口分支
  从不调 update_last_date。后果实测: repurchase 游标钉在 20261028 而磁盘已到
  20261113 (每晚重拉整段); shibor 游标停在 20261102, 每晚重下一小段且恒
  invalid_params, 静默停更 9 个交易日, 日志里连一行 ERROR 都没有
  (只有 `shibor 无新数据: 9/9 天接口报错: invalid_params x7`)。
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from zer0share.catalog import SHIBOR_SPEC
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync import SyncRuntime
from zer0share.sync._batch import BatchSyncJob, WINDOW_CHUNK_DAYS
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


def _pro_returning(calls):
    """模拟上游: 记录每次窗口参数, 返回窗口内每日一行。"""
    pro = MagicMock()

    def _shibor(start_date=None, end_date=None, **_kw):
        calls.append((start_date, end_date))
        span = pd.date_range(start_date, end_date, freq="D")
        return pd.DataFrame({"date": [d.strftime("%Y%m%d") for d in span],
                             "on": [1.5] * len(span)})

    pro.shibor.side_effect = _shibor
    return pro


def test_window_splits_long_range_and_advances_cursor(tmp_path):
    """跨 2 年的区间必须分成多段请求 (否则 date_range_too_large), 且游标推到 end。"""
    days = ["20240102", "20260105"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("shibor", "20230101")
    calls = []
    store = DailyPartitionStore(tmp_path / "shibor")
    job = BatchSyncJob(table_name="shibor", spec=SHIBOR_SPEC,
                       pro=_pro_returning(calls), store=store,
                       kind="window", api_name="shibor", date_col="date")

    job.run(rt)

    assert len(calls) >= 2, f"730 天区间应分段, 实际只打了 {len(calls)} 次"
    for s, e in calls:
        span = (pd.Timestamp(e) - pd.Timestamp(s)).days + 1
        assert span <= WINDOW_CHUNK_DAYS, f"单段 {span} 天超过安全上限"
    # 分段必须首尾相接、无重叠, 否则会漏日或重复
    assert calls[0][0] == "20230102"
    assert calls[-1][1] == "20260105"
    for (s1, e1), (s2, _e2) in zip(calls, calls[1:]):
        assert pd.Timestamp(s2) == pd.Timestamp(e1) + pd.Timedelta(days=1)
    # 游标: 窗口接口成功应答即权威覆盖到 end
    assert meta.get_last_date("shibor") == "20260105"
    meta.close()


def test_window_cursor_advances_so_next_run_is_noop(tmp_path):
    """修好游标后第二轮必须无事可做 —— 原实现每轮都重拉整段 (repurchase 实测)。"""
    days = ["20240102", "20240110"]
    rt, meta = _runtime(tmp_path, days)
    calls = []
    pro = _pro_returning(calls)
    store = DailyPartitionStore(tmp_path / "shibor")

    job = BatchSyncJob(table_name="shibor", spec=SHIBOR_SPEC, pro=pro,
                       store=store, kind="window", api_name="shibor",
                       date_col="date")
    meta.update_last_date("shibor", "20231231")
    job.run(rt)
    first = len(calls)
    assert first == 1
    assert meta.get_last_date("shibor") == "20240110"

    job.run(rt)                       # 第二轮: start=20240111 > end=20240110
    assert len(calls) == first, "游标未推进 -> 第二轮又重拉了整段"


def test_window_partial_failure_flushes_and_pins_cursor(tmp_path):
    """中途某段报错: 已取到的分段要落盘, 游标停在最后成功段末尾 (不跳到 end)。"""
    days = ["20240102", "20260105"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("shibor", "20230101")
    calls = []
    pro = _pro_returning(calls)

    ok = pro.shibor.side_effect

    def _flaky(start_date=None, end_date=None, **kw):
        if len(calls) >= 2:
            calls.append((start_date, end_date))
            raise Exception("[upstream_pool_exhausted] 数据当前不可用")
        return ok(start_date=start_date, end_date=end_date, **kw)

    pro.shibor.side_effect = _flaky
    store = DailyPartitionStore(tmp_path / "shibor")
    job = BatchSyncJob(table_name="shibor", spec=SHIBOR_SPEC, pro=pro,
                       store=store, kind="window", api_name="shibor",
                       date_col="date")

    job.run(rt)

    # 前两段成功 -> 落盘; 第三段失败 -> 游标停在第二段末尾, 不是 end
    assert store.exists("20230102"), "已成功分段的产物必须落盘"
    assert store.exists("20240102"), "第二段成功也必须落盘"
    pinned = meta.get_last_date("shibor")
    assert pinned is not None and pinned < "20260105", \
        f"分段失败时游标不能跳到 end, 实际 {pinned}"
    assert pinned == calls[1][1], \
        f"游标应停在最后成功段末尾 ({calls[1][1]}), 实际 {pinned}"
    meta.close()
