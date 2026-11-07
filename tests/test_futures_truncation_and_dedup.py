"""期货表静默截断 + 无 ts_code 表去重塌缩 (t121/t122, 2026-11-07)。

两条缺陷都是"零告警丢数据":

t121 单页封顶未翻页:
    主端点 fut_holding 单次返回上限 **4000** 行 (不是 5000)。原来一次性调用,
    2026 全部 200 个分区**精确等于 4000 行**; 上游直取分页 20261106 = 10,811 行
    (少 63%)。同批 fut_wsr / fut_settle 也是裸调用。且残页守卫按 ts_code 判,
    这几张表列名是 symbol -> guard 直接放过截断。

t122 去重键塌缩:
    partition_dedup_keys 只认 ts_code, fut_holding (列 symbol+broker) 退化成
    **仅按日期去重** -> merge 到已存在分区时整分区塌成 1 行。实测重跑一次
    6 行变 1 行, 日志照样报 ✅。
"""
from __future__ import annotations

import pandas as pd
import pytest

from zer0share.storage import DailyPartitionStore, partition_dedup_keys
from zer0share.sync._jobs import _truncated_partition


# --------------------------------------------------------------- t122 去重键
def test_dedup_keys_uses_symbol_when_no_ts_code():
    df = pd.DataFrame({"trade_date": ["20261106"], "symbol": ["IC2611.CFX"],
                       "broker": ["b1"], "vol": [1.0]})
    keys = partition_dedup_keys(df, "trade_date")
    assert "symbol" in keys and "broker" in keys


def test_rerun_merge_does_not_collapse_fut_holding(tmp_path):
    """重跑幂等性: 同一批数据 merge 两次, 行数必须不变。"""
    df = pd.DataFrame({
        "trade_date": ["20261106"] * 6,
        "symbol": ["IC2611.CFX"] * 3 + ["IF2611.CFX"] * 3,
        "broker": ["b1", "b2", "b3"] * 2,
        "vol": [1.0, 2, 3, 4, 5, 6],
    })
    store = DailyPartitionStore(tmp_path / "fut_holding")
    store.merge(df, date_col="trade_date", name="fut_holding")
    assert len(store.read("20261106")) == 6
    store.merge(df, date_col="trade_date", name="fut_holding")
    assert len(store.read("20261106")) == 6, "重跑把分区塌缩了"


def test_dedup_keys_never_degenerates_to_date_only():
    """任何表都不允许退化成仅按日期去重 —— 那必然丢行。"""
    for df, date_col in [
        (pd.DataFrame({"trade_date": ["20261106"], "symbol": ["x"], "broker": ["b"]}), "trade_date"),
        (pd.DataFrame({"date": ["20261106"], "on": [1.7], "1w": [1.8]}), "date"),
        (pd.DataFrame({"trade_date": ["20261106"], "vol": [1.0]}), "trade_date"),
    ]:
        keys = partition_dedup_keys(df, date_col)
        assert keys != [date_col], f"退化成仅 {date_col}: {list(df.columns)}"


def test_dedup_keys_preserves_ts_code_path():
    """回归: 常规 ts_code 表的键必须保持 (ts_code, trade_date)。"""
    df = pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": ["20261106"], "close": [1.0]})
    assert partition_dedup_keys(df, "trade_date") == ["ts_code", "trade_date"]


# ------------------------------------------------------- t121 截断守卫认 symbol
def test_truncated_guard_sees_symbol_tables(tmp_path):
    store = DailyPartitionStore(tmp_path / "fut_holding")
    full = pd.DataFrame({"trade_date": ["20261105"] * 20,
                         "symbol": [f"S{i}.CFX" for i in range(20)]})
    store.write("20261105", full)
    # 参照够大 (>= TRUNC_REF_FLOOR 需 >=500, 这里放开小样本走 floor 分支外的路径)
    import zer0share.sync._jobs as J
    old = J.TRUNC_REF_FLOOR
    J.TRUNC_REF_FLOOR = 5
    try:
        short = pd.DataFrame({"trade_date": ["20261106"] * 3,
                              "symbol": [f"S{i}.CFX" for i in range(3)]})
        assert _truncated_partition(store, short) is not None
        ok = pd.DataFrame({"trade_date": ["20261106"] * 20,
                           "symbol": [f"S{i}.CFX" for i in range(20)]})
        assert _truncated_partition(store, ok) is None
    finally:
        J.TRUNC_REF_FLOOR = old


def test_code_count_reads_symbol(tmp_path):
    store = DailyPartitionStore(tmp_path / "fh")
    store.write("20261106", pd.DataFrame({"trade_date": ["20261106"] * 4,
                                          "symbol": list("ABCD")}))
    assert store.code_count("20261106") == 4