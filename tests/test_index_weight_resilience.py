"""index_weight job 韧性 (2026-11-06): 单窗口重试 + 单指数失败不拖垮其余。

实测背景:
  2026-11-06 12:15 `zer0share sync --table index_weight` 在 000905.SH 第 131 个
  月度窗口撞上一次 upstream_pool_exhausted -> 原实现直接 raise 出整个 job ->
  000852.SH 一秒没跑, 且**三个指数的 sync_meta 游标一个都没写**。后果: 每轮
  `sync --all` 都从 first_date 重扫 131 个窗口, 再撞同一个抖动, 无限重演;
  磁盘停在 20260731, 而 0831/0930/1030 三期上游有数 (直取 index_weight 返
  1500/3000/150 行) —— 纯本地丢。
"""
from unittest.mock import MagicMock

import pandas as pd
import pytest

from zer0share.storage import IndexWeightStore
from zer0share.sync.index import INDEX_CODES, IndexWeightSyncJob, _index_weight_meta_key


def _rt(today="20261031"):
    meta = MagicMock()
    meta.get_last_date.return_value = None
    rt = MagicMock()
    rt.calendar.today.return_value = today
    rt.meta = meta
    return rt


def _df(index_code: str, trade_date: str, n: int = 300) -> pd.DataFrame:
    return pd.DataFrame({
        "index_code": [index_code] * n,
        "con_code": [f"{i:06d}.SZ" for i in range(n)],
        "trade_date": [trade_date] * n,
        "weight": [1.0 / n] * n,
    })


def test_transient_error_retried_on_same_window(tmp_path, monkeypatch):
    """首个窗口抛一次上游抖动 -> 重试后成功, 不整表失败。"""
    monkeypatch.setattr("zer0share.sync.index.time.sleep", lambda *_: None)
    calls = {"n": 0}

    def fetch(index_code, start, end):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("[upstream_pool_exhausted] 数据当前不可用")
        return _df(index_code, "20261030")

    job = IndexWeightSyncJob(fetch=fetch, store=IndexWeightStore(tmp_path / "iw"))
    job.run(_rt(), start_date="20261001", end_date="20261031")
    assert calls["n"] >= 2


def test_one_index_failure_does_not_block_others(tmp_path, monkeypatch):
    """000905.SH 永久失败 -> 其余指数仍跑完, 游标仍写, 末尾统一抛。"""
    monkeypatch.setattr("zer0share.sync.index.time.sleep", lambda *_: None)

    def fetch(index_code, start, end):
        if index_code == "000905.SH":
            raise RuntimeError("boom")
        return _df(index_code, "20261030")

    rt = _rt()
    job = IndexWeightSyncJob(fetch=fetch, store=IndexWeightStore(tmp_path / "iw"))
    with pytest.raises(RuntimeError, match="部分指数失败 1/4"):  # t237: 4 指数
        job.run(rt, start_date="20261001", end_date="20261031")

    written = {c.args[0] for c in rt.meta.update_last_date.call_args_list}
    assert "index_weight:399300.SZ" in written
    assert "index_weight:000852.SH" in written, "失败一个不得拖垮后续指数"
    assert "index_weight:000905.SH" not in written


def test_all_ok_no_raise(tmp_path, monkeypatch):
    monkeypatch.setattr("zer0share.sync.index.time.sleep", lambda *_: None)
    rt = _rt()
    job = IndexWeightSyncJob(
        fetch=lambda c, s, e: _df(c, "20261030"),
        store=IndexWeightStore(tmp_path / "iw"),
    )
    job.run(rt, start_date="20261001", end_date="20261031")
    written = {c.args[0] for c in rt.meta.update_last_date.call_args_list}
    assert len(INDEX_CODES) == 4  # t237: 本地加了 000300.SH
    for c in INDEX_CODES:
        assert _index_weight_meta_key(c) in written