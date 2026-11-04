"""fields 投影上限的二分取数 (2026-11-03/04 生产实测驱动)。

缺陷: datahubco 端点对**单次请求的 fields 列数**有未文档化上限 (实测
stock_basic / etf_basic = 13 列)。超出时上游抛
`[invalid_params] 业务参数缺失或格式不合法` —— 与真正的参数错误同一条报错,
所以生产日志里完全看不出是列数问题。

实测后果 (2026-11-03 16:00 生产轮):
  basic: fetch failed: [invalid_params] 业务参数缺失或格式不合法
  etf_basic: 同上
  ci_member: 同上
三张快照表每轮稳定失败, 磁盘分别冻结在 20261102 / 20261021 / 2026-10-21。

修法: 整取失败且是 invalid_params 时二分列清单, 各自分页取回后按 ts_code 合并。
不硬编码 13 —— 各端点上限不同 (fut_daily 16 列、balancesheet 152 列可一次取),
硬编码会误伤能整取的接口。
"""
import pandas as pd
import pytest

from zer0share.fetcher import _fetch_with_field_split


class _FakeEndpoint:
    """模拟"单次最多 max_cols 列"的上游端点。"""

    def __init__(self, rows: list[dict], max_cols: int):
        self.rows = rows
        self.max_cols = max_cols
        self.calls: list[list[str]] = []

    def __call__(self, cols, offset=None, limit=None):
        self.calls.append(list(cols))
        if len(cols) > self.max_cols:
            raise Exception("[invalid_params] 业务参数缺失或格式不合法；"
                            "request_id=fake")
        data = [{c: r[c] for c in cols} for r in self.rows]
        return pd.DataFrame(data)


def _rows(n=5):
    return [{"ts_code": f"00000{i}.SZ", "name": f"N{i}", "area": "深圳",
             "industry": "银行", "market": "主板", "list_date": "20200101",
             "delist_date": None} for i in range(n)]


def test_no_split_when_endpoint_accepts_all_columns():
    ep = _FakeEndpoint(_rows(), max_cols=100)
    cols = ["ts_code", "name", "area", "industry", "market", "list_date", "delist_date"]
    df = _fetch_with_field_split(ep, cols, key_cols=["ts_code"])
    assert len(ep.calls) == 1, "能整取就不该拆"
    assert list(df.columns) == cols
    assert len(df) == 5


def test_splits_when_endpoint_rejects_projection():
    """7 列清单 + 上限 4 列 -> 二分取回, 合并后列/行都完整。"""
    ep = _FakeEndpoint(_rows(), max_cols=4)
    cols = ["ts_code", "name", "area", "industry", "market", "list_date", "delist_date"]
    df = _fetch_with_field_split(ep, cols, key_cols=["ts_code"])
    assert len(df) == 5, "合并后行数必须与源一致 (outer join on ts_code)"
    for c in cols:
        assert c in df.columns, f"合并后缺列 {c}"
    assert df.loc[df["ts_code"] == "000000.SZ", "delist_date"].iloc[0] is None


def test_split_does_not_lose_rows_on_unbalanced_columns():
    """列数奇数时左右两半不等长, 仍不得丢行。"""
    ep = _FakeEndpoint(_rows(7), max_cols=3)
    cols = ["ts_code", "name", "area", "industry", "market"]      # 5 列, 上限 3
    df = _fetch_with_field_split(ep, cols, key_cols=["ts_code"])
    assert len(df) == 7
    assert set(df["ts_code"]) == {f"00000{i}.SZ" for i in range(7)}


def test_non_projection_errors_propagate():
    """真参数错误必须原样抛出, 不能被当成列数问题无限二分。"""
    def boom(cols, offset=None, limit=None):
        raise Exception("[unauthorized] token 无效")

    with pytest.raises(Exception, match="unauthorized"):
        _fetch_with_field_split(boom, ["ts_code", "name"], key_cols=["ts_code"])


def test_two_column_projection_error_propagates():
    """列数已降到 2 还在报错 -> 不是投影上限问题, 抛出去。"""
    def boom(cols, offset=None, limit=None):
        raise Exception("[invalid_params] 业务参数缺失或格式不合法")

    with pytest.raises(Exception, match="invalid_params"):
        _fetch_with_field_split(boom, ["ts_code", "name"], key_cols=["ts_code"])