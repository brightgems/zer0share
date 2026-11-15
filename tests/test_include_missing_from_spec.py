"""`--include-missing` 必须真的补历史空洞, 而不是只绕过闸门 (2026-11-15 实测).

缺陷: include_missing 原先只用于跳过 _missing_history_tables 闸门; job 内部
start_date=None 时仍走增量路径 (游标+1 → today, 且被 MAX_AUTO_DAYS_PER_RUN
截断), 于是中间空洞永远补不到:
    margin 游标 20261101 / 磁盘 92 分区 (2010:60, 2018:22, 2026:10)
    跑一轮 --include-missing: 只落 20261102~20261113 这 10 天, 游标直推到
    20261113, 2011~2025 的空洞此后没有任何一轮会再扫到。
上游实测有数 (20120104/20140102/…/20260601 各回 2~3 行), 纯本仓增量逻辑问题。

修法: start_from_spec=True 时逐表把 start_date 换成该表 spec.first_date,
job 内部按显式区间枚举全部交易日, 已落盘分区由 store.exists 跳过。
"""
import pytest

from zer0share.sync_runner import _run_job_tables_with, _spec_first_date


class _Spec:
    def __init__(self, first_date):
        self.first_date = first_date


class _FakeJob:
    def __init__(self, first_date, supports_date_range=True):
        self.spec = _Spec(first_date)
        self.supports_date_range = supports_date_range


class _FakePipeline:
    def __init__(self, registry):
        self.registry = registry
        self.calls = []

    def run(self, table, start_date=None, end_date=None):
        self.calls.append((table, start_date, end_date))


def test_start_from_spec_uses_spec_first_date():
    p = _FakePipeline({"margin": _FakeJob("20100331")})
    done, failed = _run_job_tables_with(p, ["margin"], start_from_spec=True)
    assert done == ["margin"] and failed == []
    assert p.calls == [("margin", "20100331", None)]


def test_without_flag_keeps_incremental_none():
    p = _FakePipeline({"margin": _FakeJob("20100331")})
    _run_job_tables_with(p, ["margin"])
    assert p.calls == [("margin", None, None)]


def test_explicit_start_date_wins_over_spec():
    p = _FakePipeline({"margin": _FakeJob("20100331")})
    _run_job_tables_with(p, ["margin"], start_date="20260101", start_from_spec=True)
    assert p.calls == [("margin", "20260101", None)]


def test_per_table_first_date_not_shared():
    p = _FakePipeline({"margin": _FakeJob("20100331"),
                       "stk_holdertrade": _FakeJob("20100101")})
    _run_job_tables_with(p, ["margin", "stk_holdertrade"], start_from_spec=True)
    assert p.calls == [("margin", "20100331", None),
                       ("stk_holdertrade", "20100101", None)]


def test_job_without_spec_falls_back_to_incremental():
    class _Bare:
        supports_date_range = False
    p = _FakePipeline({"weird": _Bare()})
    assert _spec_first_date(p.registry["weird"]) is None
    _run_job_tables_with(p, ["weird"], start_from_spec=True)
    assert p.calls == [("weird", None, None)]


def test_signature_exposes_start_from_spec():
    import inspect
    from zer0share.sync_runner import run_job_tables
    assert "start_from_spec" in inspect.signature(run_job_tables).parameters