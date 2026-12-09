"""T100: index_daily 同步静默空跑回归测试.

根因 (2026-11-02 实测): 游标 `sync_meta.index_daily` 从未写入 -> `start` 每次
回退到 INDEX_DAILY_SPEC.first_date (19901219) -> 上游返回
`[date_range_too_large] 历史区间超过单次安全范围` -> 11 个 code 全抛异常 ->
`all_frames` 空 -> 在前置 return 里静默跳过 -> 游标仍不写 -> 死循环空跑.

本测试锁死三条不变量:
  1. 无游标时 start 从磁盘分区 max 续, 不退化到 first_date;
  2. 超长区间被切成连续子窗口 (首尾相接, 无空隙, 每段 <= years);
  3. 全部请求失败必须 raise, 不得静默 return (这是"零产出 + exit 0"的入口).
"""
from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

import zer0share.sync.index as sync_index
from zer0share.catalog import INDEX_DAILY_SPEC
from zer0share.storage import DailyPartitionStore
from zer0share.sync.index import _chunk_range, IndexDailySyncJob


@pytest.fixture(autouse=True)
def _no_retry_sleep(monkeypatch):
    """把真实退避 (5/15/45s) 置零 —— 生产重试在测试里只会白等 65s × code 数."""
    monkeypatch.setattr(sync_index, "_RETRY_DELAYS", (0, 0, 0))


def test_chunk_range_covers_without_gaps():
    windows = _chunk_range("19901219", "20261102", years=3)
    assert windows[0][0] == "19901219"
    assert windows[-1][1] == "20261102"
    prev_end = None
    for s, e in windows:
        d0 = dt.date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        d1 = dt.date(int(e[:4]), int(e[4:6]), int(e[6:8]))
        assert d0 <= d1
        # 每段不超 3 年 + 1 天
        assert (d1 - d0).days <= 3 * 366 + 1
        if prev_end is not None:
            assert d0 == prev_end + dt.timedelta(days=1), "子窗口必须首尾相接, 不能漏日"
        prev_end = d1


def test_chunk_range_short_range_single_window():
    assert _chunk_range("20260814", "20261102") == [("20260814", "20261102")]
    assert _chunk_range("20260101", "20260101") == [("20260101", "20260101")]


def test_chunk_range_leap_day():
    # 20200229 + 3 年 -> 20230228 (无 2/29), 不得抛 ValueError
    windows = _chunk_range("20200229", "20260101")
    assert windows[0][0] == "20200229"
    assert windows[-1][1] == "20260101"


class _Meta:
    def __init__(self):
        self.written: list[tuple[str, str]] = []

    def get_last_date(self, _name):
        return None

    def update_last_date(self, name, last_date):
        self.written.append((name, last_date))


class _Calendar:
    def today(self):
        return "20261102"


class _Notifier:
    def __init__(self):
        self.msgs: list[str] = []

    def send(self, msg):
        self.msgs.append(str(msg))

    def send_success(self, msg):  # t258c: 上游 notifier 新增成功消息通道
        self.msgs.append(str(msg))


class _RT:
    def __init__(self):
        self.meta = _Meta()
        self.calendar = _Calendar()
        self.notifier = _Notifier()


class _Fetcher:
    """上游 stub: 区间超 3 年 -> date_range_too_large; 否则返回该窗口的交易日帧."""

    def __init__(self, fail_all: bool = False):
        self.calls: list[tuple[str, str, str]] = []
        self.fail_all = fail_all

    def __call__(self, ts_code, start_date, end_date):
        if self.fail_all:
            raise RuntimeError("[upstream_pool_exhausted] 数据当前不可用")
        self.calls.append((ts_code, start_date, end_date))
        d0 = dt.date(int(start_date[:4]), int(start_date[4:6]), int(start_date[6:8]))
        d1 = dt.date(int(end_date[:4]), int(end_date[4:6]), int(end_date[6:8]))
        if (d1 - d0).days > 3 * 366 + 1:
            raise RuntimeError("[date_range_too_large] 历史区间超过单次安全范围")
        days = []
        cur = d0
        while cur <= d1:
            if cur.weekday() < 5:
                days.append(cur)
            cur += dt.timedelta(days=1)
        if not days:
            return pd.DataFrame(columns=INDEX_DAILY_SPEC.columns)
        return pd.DataFrame({
            "ts_code": [ts_code] * len(days),
            "trade_date": [d.strftime("%Y%m%d") for d in days],
            "close": [1.0] * len(days),
        })


def test_no_cursor_resumes_from_disk_not_first_date(tmp_path):
    """游标缺失时必须从磁盘 max 续。磁盘 max=20260813 -> 只请求 20260814~20261102。"""
    store_dir = tmp_path / "index" / "index_daily"
    DailyPartitionStore(store_dir).write("20260813", pd.DataFrame({
        "ts_code": ["000300.SH"], "trade_date": ["20260813"], "close": [1.0]}))

    fetch = _Fetcher()
    job = IndexDailySyncJob(fetch=fetch, store=DailyPartitionStore(store_dir))
    job.run(_RT())

    assert fetch.calls, "应当发起请求"
    starts = {c[1] for c in fetch.calls}
    assert "19901219" not in starts, "不得退化到 first_date 全历史请求"
    assert starts == {"20260814"}, f"应从 20260814 续, got {starts}"


def test_max_partition_date_matches_production_dir_type(tmp_path):
    """`_max_partition_date` 必须在**生产入参形态**下可用。

    排查记录 (避免后人重复踩): 巡检时用 `DailyPartitionStore('/quantdata/...')` 传
    **str** 探测, 得到 None, 一度误判为 glob 类型缺陷。实测生产链路
    (`load_config()` -> `cfg.data_dir`) 给的是 **Path** (`PosixPath`), Path.glob 正常,
    原始实现本就可用。str 形态连 `store.write()` 都会 `str / str` TypeError,
    不是本仓支持的用法。这里按生产形态 (Path) 断言, 并顺带覆盖 Path 传入。
    """
    store_dir = tmp_path / "index" / "index_daily"   # Path, 与 cfg.data_dir 同型
    store = DailyPartitionStore(store_dir)
    store.write("20260813", pd.DataFrame({
        "ts_code": ["000300.SH"], "trade_date": ["20260813"], "close": [1.0]}))

    job = IndexDailySyncJob(fetch=_Fetcher(), store=store)
    assert job._max_partition_date() == "20260813"
    # 空目录 -> None (调用方据此回退 first_date)
    empty = IndexDailySyncJob(fetch=_Fetcher(),
                              store=DailyPartitionStore(tmp_path / "none"))
    assert empty._max_partition_date() is None


def test_all_fetch_failures_raise_not_silent(tmp_path):
    """全部请求失败必须 raise (不得静默 return), 否则就是'零产出 + exit 0'。"""
    store_dir = tmp_path / "index" / "index_daily"
    DailyPartitionStore(store_dir).write("20260813", pd.DataFrame({
        "ts_code": ["000300.SH"], "trade_date": ["20260813"], "close": [1.0]}))

    job = IndexDailySyncJob(fetch=_Fetcher(fail_all=True),
                            store=DailyPartitionStore(store_dir))
    with pytest.raises(RuntimeError, match="index_daily"):
        job.run(_RT())


def test_long_range_is_chunked(tmp_path):
    """显式传 1990 起的长区间: 必须走分段, stub 只在超长时抛错 -> 全部窗口成功。"""
    store_dir = tmp_path / "index" / "index_daily"
    fetch = _Fetcher()
    job = IndexDailySyncJob(fetch=fetch, store=DailyPartitionStore(store_dir))
    rt = _RT()
    job.run(rt, start_date="19901219", end_date="19940101")

    spans = [(c[1], c[2]) for c in fetch.calls]
    assert spans, "应当发起请求"
    # 每段都不超过 3 年 -> 说明被切了 (直接一次请求会触发 stub 的 date_range_too_large)
    for s, e in spans:
        d0 = dt.date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        d1 = dt.date(int(e[:4]), int(e[4:6]), int(e[6:8]))
        assert (d1 - d0).days <= 3 * 366 + 1
    assert rt.meta.written, "成功写入后必须推进游标"