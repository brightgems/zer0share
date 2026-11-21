# t197-ii: 逐只 stock 表股级冷却 —— 0 行股票 N 天内不重复请求, 有新行立即解禁
from __future__ import annotations

import pandas as pd

from zer0share.storage import MetaStore
from zer0share.sync._batch import BatchSyncJob


class FakePro:
    def __init__(self, rows_by_code: dict[str, int]):
        self.rows_by_code = rows_by_code
        self.calls: list[str] = []

    def __getattr__(self, name):
        def _f(ts_code=None, **kw):
            self.calls.append(ts_code)
            n = self.rows_by_code.get(ts_code, 0)
            if n == 0:
                return pd.DataFrame()
            return pd.DataFrame({"ts_code": [ts_code] * n, "end_date": ["20261031"] * n})
        return _f


class RT:
    def __init__(self, meta):
        self.meta = meta


def make_syncer(pro, tmp_path):
    s = BatchSyncJob.__new__(BatchSyncJob)
    s._pro = pro
    s.api_name = "income"
    s.table_name = "income"
    s.kind = "stock"
    s.extra_params = {}
    s.page_size = 0
    s.paginate = False
    s._truncated = False
    s._done_codes = 0
    s.sleep = 0
    s.spec = type("S", (), {"name": "income"})()
    s.store = type("St", (), {"merge": lambda self, df, **kw: 0})()
    return s


def run_rounds(tmp_path, rows_by_code, codes, n_rounds, monkeypatch):
    """跑 n 轮同一窗口, 返回每轮的真实 API 调用列表。"""
    monkeypatch.setenv("ZER0SHARE_STOCK_COOLDOWN_DAYS", "7")
    meta_db = tmp_path / "meta.duckdb"
    calls_per_round = []
    for _ in range(n_rounds):
        pro = FakePro(dict(rows_by_code))
        with MetaStore(meta_db) as meta:
            s = make_syncer(pro, tmp_path)
            s._fetch_codes(list(codes), "20261101", "20261120", rt=RT(meta))
        calls_per_round.append(list(pro.calls))
    return calls_per_round, meta_db


def test_cool_skip_and_uncool(tmp_path, monkeypatch):
    codes = ["A.SH", "B.SH", "C.SH", "D.SH"]
    rows = {"A.SH": 2, "B.SH": 0, "C.SH": 0, "D.SH": 0}
    calls, meta_db = run_rounds(tmp_path, rows, codes, 2, monkeypatch)
    # 第一轮: 全量请求
    assert sorted(calls[0]) == sorted(codes)
    # 第一轮后 B/C/D 进冷却, A 不在
    with MetaStore(meta_db) as meta:
        cooled = meta.cooled_codes("income", "20261120")
        assert cooled == {"B.SH", "C.SH", "D.SH"}
    # 第二轮: 只请求 A (B/C/D 冷却跳过, 不耗请求)
    assert calls[1] == ["A.SH"]
    # 有新行的 A 保持活跃; 0 行的仍在冷却
    with MetaStore(meta_db) as meta:
        assert meta.cooled_codes("income", "20261120") == {"B.SH", "C.SH", "D.SH"}


def test_new_rows_reactivates(tmp_path, monkeypatch):
    # B 第一轮 0 行进冷却; 第二轮模拟披露季 B 有行 → 解除后第三轮继续请求
    codes = ["A.SH", "B.SH"]
    monkeypatch.setenv("ZER0SHARE_STOCK_COOLDOWN_DAYS", "7")
    meta_db = tmp_path / "meta.duckdb"

    class TogglingPro(FakePro):
        def __init__(self):
            super().__init__({"A.SH": 1, "B.SH": 0})
            self.round_no = 0

        def __getattr__(self, name):
            base = super().__getattr__(name)
            def _f(ts_code=None, **kw):
                if ts_code == "B.SH" and self.round_no >= 2:
                    self.rows_by_code["B.SH"] = 3
                return base(ts_code=ts_code, **kw)
            return _f

    calls_per_round = []
    for rnd in range(3):
        if rnd == 2:
            # 模拟冷却自然过期
            with MetaStore(meta_db) as meta:
                meta.uncool("income", ["B.SH"])
        pro = TogglingPro()
        pro.round_no = rnd
        with MetaStore(meta_db) as meta:
            s = make_syncer(pro, tmp_path)
            s._fetch_codes(list(codes), "20261101", "20261120", rt=RT(meta))
        calls_per_round.append(list(pro.calls))
    # 轮1: A,B 都查 (B 0 行 → 冷却)
    assert sorted(calls_per_round[0]) == ["A.SH", "B.SH"]
    # 轮2: B 冷却跳过 → 只有 A
    assert calls_per_round[1] == ["A.SH"]
    # 轮3: 过期后 B 重新被请求 (且真拿到新行, 冷却不再登记)
    assert sorted(calls_per_round[2]) == ["A.SH", "B.SH"]
    with MetaStore(meta_db) as meta:
        assert "B.SH" not in meta.cooled_codes("income", "20261120")


def test_disabled_by_env(tmp_path, monkeypatch):
    codes = ["B.SH", "C.SH"]
    monkeypatch.setenv("ZER0SHARE_STOCK_COOLDOWN_DAYS", "0")
    meta_db = tmp_path / "meta.duckdb"
    for _ in range(2):
        pro = FakePro({"B.SH": 0, "C.SH": 0})
        with MetaStore(meta_db) as meta:
            s = make_syncer(pro, tmp_path)
            s._fetch_codes(list(codes), "20261101", "20261120", rt=RT(meta))
        assert sorted(pro.calls) == sorted(codes)  # 关闭时每晚全量
    with MetaStore(meta_db) as meta:
        assert meta.cooled_codes("income", "20261120") == set()
