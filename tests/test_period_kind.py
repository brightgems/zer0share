"""kind="period" (按报告期拉全市场) 的行为测试 (2026-11-15).

背景: 财报表一直是 kind="stock" 逐只拉 (5,923 只 × ~0.3s ≈ 30 分钟/表),
单轮预算下只啃得动一小撮股票, Q3 披露高峰的数据进不来。曾把 fina_indicator
改成 kind="period" (当时观察到 period=20260930 一次返 6,701 行), 但同日 16:43
复测: 不带 ts_code 的全市场 period 查询三次重试全 upstream_pool_exhausted、
另一次 Read timed out, 而 ts_code=000001.SZ&period=20260930 正常 —— 上线期间
fina_indicator 连续 5 轮零进度, 已回退为 stock。period 代码路径保留待用。

这套测试钉住四件事:
  1. recent_periods 的语义 (回看已到期报告期, 不是窗口内季末);
  2. 四张财报表当前都必须是 stock (period 全市场查询在本端点不可用);
  3. kind="period" 真的按 period 取数、不传 limit/offset、按 end_date 落分区、
     并把游标推到 end (否则每轮重复拉同一期) —— 用 fake pro 直接驱动;
  4. 若将来某张表改回 period, 必须同时验证上行链路, 不能只凭一次成功观测。
"""
from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

from zer0share.sync._batch import BatchSyncJob, recent_periods
from zer0share.sync._batch_jobs import BATCH_TABLES, _SPECS


def test_recent_periods_uses_elapsed_periods_not_window() -> None:
    """回看的是「已到期报告期」, 与 last+1~today 的窗口无关。"""
    assert recent_periods("20261115", 2) == ["20260630", "20260930"]
    assert recent_periods("20261115", 4) == ["20251231", "20260331",
                                             "20260630", "20260930"]
    # 报告期当天 (元旦前) 也算已到期
    assert recent_periods("20261231", 1) == ["20261231"]


def test_recent_periods_zero_lookback_is_empty() -> None:
    assert recent_periods("20261115", 0) == []


def test_financial_kind_per_table() -> None:
    """period 引擎保留但默认不挂任何财报 (2026-11-15 实测)。

    上游对这个按报告期取全市场的入口时好时坏 (一次返 6,701 行, 更多时候
    upstream_pool_exhausted), 挂上就是连续多轮零进度。默认全部留 stock,
    谁要启用先直连验证, 别让 nightly 变成空转。
    t213 (2026-11-19): fina_indicator 逐只窗口恒 0 行结构性冻死, 改
    full_stock 周更 + page_size=100 翻页 (上游单请求硬只回 100 行)。
    """
    kind = {t: BATCH_TABLES[t][0] for t in
            ("income", "balancesheet", "cashflow", "fina_indicator")}
    assert kind["fina_indicator"] == "full_stock"
    assert {kind["income"], kind["balancesheet"], kind["cashflow"]} == {"stock"}
    assert BATCH_TABLES["fina_indicator"][2] == "end_date"
    assert list(BATCH_TABLES["fina_indicator"])[4] == 100  # page_size
    assert _SPECS["fina_indicator"].date_column == "end_date"


class _FakeStore:
    def __init__(self) -> None:
        self.written: dict[str, int] = {}
        self.merged = None

    def exists(self, d: str) -> bool:
        return d in self.written

    def merge(self, df, date_col="trade_date", name=""):
        self.merged = df.copy()
        for d in df[date_col].astype(str).unique():
            self.written[d] = int((df[date_col].astype(str) == d).sum())
        return len(self.written)

    def partitions(self):
        return sorted(self.written)


class _FakeMeta:
    def __init__(self) -> None:
        self.d: dict[str, str] = {}

    def get_last_date(self, t):
        v = self.d.get(t)
        return dt.date(int(v[:4]), int(v[4:6]), int(v[6:])) if v else None

    def update_last_date(self, t, d):
        if isinstance(d, dt.date):
            d = d.strftime("%Y%m%d")
        self.d[t] = d

    def clear_bulk_ckpt(self, t):
        pass

    def bump_zero_progress(self, t):
        return 1

    def clear_zero_progress(self, t):
        pass


class _FakeCal:
    def today(self) -> str:
        return "20261115"


class _FakeNotifier:
    def __init__(self) -> None:
        self.msgs: list[str] = []

    def send(self, m, *a, **k) -> None:
        self.msgs.append(str(m))


class _RT:
    def __init__(self) -> None:
        self.calendar = _FakeCal()
        self.meta = _FakeMeta()
        self.notifier = _FakeNotifier()


class _FakePro:
    """记录调用参数, 每期返 2 行 (end_date 不同 -> 两个分区)。"""

    def __init__(self, df: pd.DataFrame) -> None:
        self.calls: list[dict] = []
        self._df = df

    def fina_indicator(self, **kw):
        self.calls.append(kw)
        return self._df.copy()


@pytest.fixture()
def job_and_pro():
    df = pd.DataFrame({
        "ts_code": ["000001.SZ", "000002.SZ"],
        "end_date": ["20260930", "20260930"],
        "roe": [1.0, 2.0],
    })
    spec = _SPECS["fina_indicator"]
    store = _FakeStore()
    pro = _FakePro(df)
    job = BatchSyncJob(table_name="fina_indicator", spec=spec, pro=pro,
                       store=store, kind="period", date_col="end_date")
    return job, pro, store


def test_period_kind_fetches_by_period_without_pagination(job_and_pro) -> None:
    job, pro, store = job_and_pro
    rt = _RT()
    job.run(rt, start_date=None, end_date=None)

    periods = [c["period"] for c in pro.calls]
    assert periods == ["20260630", "20260930"], "应回看最近 2 期"
    for c in pro.calls:
        assert "limit" not in c and "offset" not in c, \
            "period 端点传 limit/offset 会被上游拒 (upstream_pool_exhausted)"
    assert "20260930" in store.written, "应按 end_date 落分区"
    # 游标推到 end, 否则每轮重复拉同一期
    assert rt.meta.d["fina_indicator"] == "20261115"


def test_period_kind_congestion_raises_for_table_retry(job_and_pro) -> None:
    """整期取数全被池拥塞打空时必须抛错, 让 sync_runner 的表级重试接住。"""
    job, pro, store = job_and_pro

    def _boom(**kw):
        pro.calls.append(kw)
        raise RuntimeError("[upstream_pool_exhausted] 数据当前不可用")

    pro.fina_indicator = _boom  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match="上游拥塞"):
        job.run(_RT(), start_date=None, end_date=None)


def test_period_kind_param_error_does_not_raise(job_and_pro) -> None:
    """参数类错误 (invalid_params) 不该重试整表 —— 重试只是浪费预算。"""
    job, pro, store = job_and_pro

    def _bad(**kw):
        pro.calls.append(kw)
        raise RuntimeError("[invalid_params] 业务参数缺失或格式不合法")

    pro.fina_indicator = _bad  # type: ignore[assignment]
    job.run(_RT(), start_date=None, end_date=None)  # 不抛