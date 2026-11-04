"""`include_missing` 闸门 (2026-11-04 实测驱动)。

缺陷: `run_sync(include_missing=...)` 参数**声明了但从未使用** —— 全仓库只有
签名与 CLI 传参两处引用。所以 `sync --all` 对"半截冻在历史里"的表无条件发起
全历史回补:
    fut_holding  游标 2004-03-31 / 磁盘 696 分区 / 最近 20041129
    fut_settle   游标 2016-12-20 / 磁盘 1273 分区 / 最近 20170331
每轮都从游标续补到今天 (2384~5488 个交易日), 白跑数小时, 把同批次其它表挤掉。

闸门判据刻意保守 —— 误杀一张正常表会让它永远不同步:
  1. 游标必须存在 (游标为 None = 正常冷启动, 不拦)
  2. 分区数 < MIN_PARTITIONS_FOR_BUILT
  3. 最近分区比今天旧 STALE_YEARS 以上 (排除"刚回补完一小段")
"""
import datetime as dt
from pathlib import Path

import pandas as pd
import pytest

from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync_runner import _missing_history_tables


class _Cfg:
    def __init__(self, data_dir, db_path):
        self.data_dir = data_dir
        self.db_path = db_path


@pytest.fixture()
def env(tmp_path):
    cfg = _Cfg(tmp_path / "data", tmp_path / "meta.duckdb")
    meta = MetaStore(cfg.db_path)

    # 半截表: 游标很早, 分区少, 最近分区远早于今天
    stub = DailyPartitionStore(cfg.data_dir / "futures" / "fut_holding")
    for d in ("20040107", "20040108", "20040109"):
        stub.write(d, pd.DataFrame({"ts_code": ["IF2004"]}))
    meta.update_last_date("fut_holding", "20040109")

    # 正常表: 分区多, 贴近今天
    full = DailyPartitionStore(cfg.data_dir / "futures" / "fut_daily")
    today = dt.date.today().strftime("%Y%m%d")
    for i in range(2100):
        full.write(f"2020{i % 12 + 1:02d}{i % 28 + 1:02d}", pd.DataFrame({"x": [i]}))
    full.write(today, pd.DataFrame({"x": [1]}))
    meta.update_last_date("fut_daily", today)

    # 冷启动表: 无游标
    cold = DailyPartitionStore(cfg.data_dir / "stock" / "block_trade")
    cold.write("20240102", pd.DataFrame({"x": [1]}))

    meta.close()
    return cfg, meta, today


def test_flags_half_built_table(env):
    cfg, meta, today = env
    assert _missing_history_tables(cfg, ["fut_holding"]) == ["fut_holding"]
    meta.close()


def test_does_not_flag_healthy_table(env):
    cfg, meta, today = env
    assert _missing_history_tables(cfg, ["fut_daily"]) == []
    meta.close()


def test_flags_cold_start_table_with_old_partial_data(env):
    """cursor=None + 只有很旧的分区 = 每轮从 spec.first_date 全历史重扫,
    与"半截表"代价相同, 同样要拦 (实测 fut_weekly: 6 分区/最近 19950526)。"""
    cfg, meta, today = env
    assert _missing_history_tables(cfg, ["block_trade"]) == ["block_trade"]
    meta.close()


def test_does_not_flag_truly_empty_table(tmp_path):
    """目录完全空 = 正常冷启动, 交给 spec.first_date 起步逻辑, 闸门不管。"""
    cfg = _Cfg(tmp_path / "data", tmp_path / "meta.duckdb")
    (cfg.data_dir / "stock" / "block_trade").mkdir(parents=True, exist_ok=True)
    meta = MetaStore(cfg.db_path)
    try:
        assert _missing_history_tables(cfg, ["block_trade"]) == []
    finally:
        meta.close()


def test_does_not_flag_table_with_recent_partition_but_no_cursor(tmp_path):
    """上游最近才出数/刚建成半截但已到近期: base >= cut, 不得拦。"""
    cfg = _Cfg(tmp_path / "data", tmp_path / "meta.duckdb")
    store = DailyPartitionStore(cfg.data_dir / "stock" / "block_trade")
    store.write(dt.date.today().strftime("%Y%m%d"), pd.DataFrame({"x": [1]}))
    meta = MetaStore(cfg.db_path)
    meta.close()
    assert _missing_history_tables(cfg, ["block_trade"]) == []


def test_returns_only_suspects_from_mixed_list(env):
    cfg, meta, today = env
    got = _missing_history_tables(cfg, ["fut_holding", "fut_daily"])
    assert got == ["fut_holding"]
    meta.close()


def test_meta_lock_failure_fails_open(tmp_path):
    """拿不到台账就放行 (宁放过不误杀), 不得因锁冲突让整轮 sync 崩掉。"""
    cfg = _Cfg(tmp_path / "data", tmp_path / "locked.duckdb")
    holder = MetaStore(cfg.db_path)
    try:
        assert _missing_history_tables(cfg, ["fut_holding"]) == []
    finally:
        holder.close()