"""单表单轮时长上限 + 整轮预算下发 (2026-11-06 实测驱动)。

缺陷 (2026-11-04 16:00 那轮, 至 11-06 03:16 仍在跑):
  `run_sync(budget_seconds=...)` 只在**表与表之间**判断预算, 一张表内部跑多久
  都不管; 而 `--budget-seconds` 的 click default=None 直接透传给 run_sync,
  默认值 780s 从来没生效过。结果 `zer0share sync --all` 的逐只腿
  (top10_floatholders: 5921 只 × ~2.5s ≈ 4h) 把整轮拖到 35h, 一直占着
  meta.duckdb 单写锁 -> 次日 16:00 cron 抢锁失败 (exit 9), 12 张批量表一秒没跑。

三条约束:
  1. CLI: --budget-seconds 缺省 -> DEFAULT_BUDGET_SECONDS (0 或负 = 不限);
  2. job: 逐只/逐日循环内检查单表耗时, 超上限即收尾落盘, 游标不推进,
     余量留给下轮;
  3. runner: 把「本批剩余预算」下发给单表上限, 保证整轮有界。
"""
from unittest.mock import MagicMock, patch

import os

import pandas as pd
import pytest
from click.testing import CliRunner

from zer0share.catalog import DAILY_KLINE_SPEC
from zer0share.cli import DEFAULT_BUDGET_SECONDS, cli
from zer0share.storage import DailyPartitionStore
from zer0share.sync import _batch
from zer0share.sync._batch import BatchSyncJob


# ------------------------------------------------------ CLI 默认预算生效

def _mock_pipeline():
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False
    reg = MagicMock()
    reg.__contains__ = lambda self, k: True
    reg.get = lambda k: MagicMock(supports_date_range=True)
    pipeline.registry = reg
    return pipeline


def test_cli_passes_default_budget_when_flag_absent():
    runner = CliRunner()
    with patch("zer0share.cli._make_pipeline", return_value=_mock_pipeline()), \
         patch("zer0share.cli.run_sync") as run_sync:
        run_sync.return_value = MagicMock(failed=[], summary=lambda: "")
        result = runner.invoke(cli, ["sync", "--table", "daily_kline"])

    assert result.exit_code == 0
    assert run_sync.call_args.kwargs["budget_seconds"] == DEFAULT_BUDGET_SECONDS


def test_cli_zero_budget_means_unlimited():
    runner = CliRunner()
    with patch("zer0share.cli._make_pipeline", return_value=_mock_pipeline()), \
         patch("zer0share.cli.run_sync") as run_sync:
        run_sync.return_value = MagicMock(failed=[], summary=lambda: "")
        result = runner.invoke(cli, ["sync", "--table", "daily_kline",
                                     "--budget-seconds", "0"])

    assert result.exit_code == 0
    assert run_sync.call_args.kwargs["budget_seconds"] is None


def test_cli_explicit_budget_wins():
    runner = CliRunner()
    with patch("zer0share.cli._make_pipeline", return_value=_mock_pipeline()), \
         patch("zer0share.cli.run_sync") as run_sync:
        run_sync.return_value = MagicMock(failed=[], summary=lambda: "")
        result = runner.invoke(cli, ["sync", "--table", "daily_kline",
                                     "--budget-seconds", "42"])

    assert result.exit_code == 0
    assert run_sync.call_args.kwargs["budget_seconds"] == 42.0


# ------------------------------------------------------ 单表时长上限

def _stock_job(tmp_path, codes):
    return BatchSyncJob(
        table_name="top10_floatholders",
        spec=DAILY_KLINE_SPEC,
        pro=MagicMock(),
        store=DailyPartitionStore(tmp_path / "tbl"),
        kind="stock",
        date_col="end_date",
        codes=codes,
    )


def test_fetch_codes_stops_at_table_time_cap(tmp_path, monkeypatch):
    """超过单表上限即 break, 已取到的行保留, 标记 _truncated。"""
    job = _stock_job(tmp_path, [f"{i:06d}.SZ" for i in range(100)])
    calls = {"n": 0}

    def fake_fetch(pro, api_name, params, paginate=None, sleep=0, page_size=None):
        calls["n"] += 1
        return pd.DataFrame({"ts_code": [params["ts_code"]]}), None

    monkeypatch.setattr(_batch, "_fetch_paged", fake_fetch)
    # 第 5 只之后 clock 跳到超限值 -> 立刻收尾
    ticks = iter([0, 0, 0, 0, 0, 10_000, 10_000, 10_000])
    monkeypatch.setattr(_batch.time, "monotonic", lambda: next(ticks, 10_000))
    monkeypatch.setattr(_batch, "MAX_TABLE_SECONDS", 3600.0)
    _batch.set_cap_override(None)

    df, _summary = job._fetch_codes(job.codes, "20260101", "20261031")

    assert job._truncated is True
    # 并发按块提交 (2026-11-13): 已提交的块会跑完, 允许块大小的有界超出,
    # 但绝不能跑满 100 只。
    workers = int(os.environ.get("ZER0SHARE_STOCK_WORKERS", "6"))
    assert calls["n"] <= workers * 4 + 1, f"应收尾而不是跑满: {calls['n']}"
    assert df is not None
    # 落盘行数 == 真正收下结果的只数 (断点口径一致, 不把没跑的算进断点)
    assert len(df) == job._done_codes


def test_fetch_codes_without_cap_runs_all(tmp_path, monkeypatch):
    job = _stock_job(tmp_path, [f"{i:06d}.SZ" for i in range(12)])
    calls = {"n": 0}

    def fake_fetch(pro, api_name, params, paginate=None, sleep=0, page_size=None):
        calls["n"] += 1
        return pd.DataFrame({"ts_code": [params["ts_code"]]}), None

    monkeypatch.setattr(_batch, "_fetch_paged", fake_fetch)
    monkeypatch.setattr(_batch, "MAX_TABLE_SECONDS", 0.0)   # 0 = 不限
    _batch.set_cap_override(None)

    df, _ = job._fetch_codes(job.codes, "20260101", "20261031")

    assert job._truncated is False
    assert calls["n"] == 12
    assert df is not None and len(df) == 12


def test_cap_override_takes_precedence():
    """runner 下发的剩余预算必须能收紧单表上限。"""
    _batch.set_cap_override(30.0)
    try:
        assert _batch.effective_cap() == 30.0
    finally:
        _batch.set_cap_override(None)
    assert _batch.effective_cap() == _batch.MAX_TABLE_SECONDS


# ------------------------------------------------- 按股断点写回 (2026-11-13)
#
# 缺陷: `_fetch_codes` 读侧 `get_bulk_ckpt` 一直在用, 但写侧 `set_bulk_ckpt`
# **从未被调用** -> 检查点永远是 0, 每轮从第 1 只重啃。实测 weekly 20261106
# 分区只有 132/5923 只, monthly 20261030 只有 4073/5923, 财报五表每轮 ~50 只,
# 永久卡在头部 (游标不推进)。断点必须落盘才能跨轮推进。

class _RT:
    def __init__(self, meta):
        self.meta = meta


def test_fetch_codes_writes_checkpoint_on_truncation(tmp_path, monkeypatch):
    from zer0share.storage import MetaStore

    meta = MetaStore(tmp_path / "meta.duckdb")
    job = _stock_job(tmp_path, [f"{i:06d}.SZ" for i in range(100)])

    def fake_fetch(pro, api_name, params, paginate=None, sleep=0, page_size=None):
        return pd.DataFrame({"ts_code": [params["ts_code"]]}), None

    monkeypatch.setattr(_batch, "_fetch_paged", fake_fetch)
    ticks = iter([0, 0, 0, 0, 0, 10_000, 10_000])
    monkeypatch.setattr(_batch.time, "monotonic", lambda: next(ticks, 10_000))
    monkeypatch.setattr(_batch, "MAX_TABLE_SECONDS", 3600.0)
    _batch.set_cap_override(None)

    job._fetch_codes(job.codes, "20260101", "20261031", rt=_RT(meta))

    assert job._truncated is True
    saved = meta.get_bulk_ckpt("top10_floatholders", "20260101", "20261031")
    # 断点 == 真正已收结果的只数 (严格有序, 不把并发在途的算进去)
    assert saved == job._done_codes
    assert saved < 100, f"必须截断而不是跑满, 实际 {saved}"

    # 下轮同窗口从断点续: 不应再请求已完成的那些
    seen = []

    def fake_fetch2(pro, api_name, params, paginate=None, sleep=0, page_size=None):
        seen.append(params["ts_code"])
        return pd.DataFrame({"ts_code": [params["ts_code"]]}), None

    monkeypatch.setattr(_batch, "_fetch_paged", fake_fetch2)
    monkeypatch.setattr(_batch, "MAX_TABLE_SECONDS", 0.0)
    job2 = _stock_job(tmp_path, job.codes)
    job2._fetch_codes(job2.codes, "20260101", "20261031", rt=_RT(meta))

    assert seen[0] == f"{saved:06d}.SZ", f"应从断点 {saved} 续传, 实际从 {seen[0]}"
    assert len(seen) == 100 - saved