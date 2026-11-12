import pandas as pd
import pytest

from zer0share.storage import (
    MetaStore,
    read_trade_cal,
    write_trade_cal,
)


@pytest.fixture
def store(tmp_path):
    s = MetaStore(tmp_path / "meta.duckdb")
    yield s
    s.close()


def test_init_creates_table(store):
    assert store.get_last_date("daily_kline") is None


def test_update_and_get_last_date(store):
    store.update_last_date("daily_kline", "20240115")
    assert store.get_last_date("daily_kline") == "20240115"


def test_update_overwrites_previous(store):
    store.update_last_date("daily_kline", "20240101")
    store.update_last_date("daily_kline", "20240131")
    assert store.get_last_date("daily_kline") == "20240131"


def test_different_table_names_are_independent(store):
    store.update_last_date("daily_kline", "20240110")
    store.update_last_date("basic", "20240220")
    assert store.get_last_date("daily_kline") == "20240110"
    assert store.get_last_date("basic") == "20240220"


def test_context_manager(tmp_path):
    with MetaStore(tmp_path / "meta.duckdb") as store:
        store.update_last_date("daily_kline", "20240101")
        assert store.get_last_date("daily_kline") == "20240101"


def test_write_and_read_trade_cal(tmp_path):
    df = pd.DataFrame({
        "exchange": ["SSE", "SSE"],
        "cal_date": ["20240102", "20240103"],
        "is_open": [True, False],
        "pretrade_date": ["20231229", "20240102"],
    })
    write_trade_cal(tmp_path, "SSE", df)
    result = read_trade_cal(tmp_path, "SSE")
    assert len(result) == 2
    assert (tmp_path / "stock" / "trade_cal" / "exchange=SSE" / "data.parquet").exists()


def test_read_trade_cal_returns_empty_if_not_exists(tmp_path):
    result = read_trade_cal(tmp_path, "SSE")
    assert result.empty


def test_load_trade_cal_from_parquet(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    df = pd.DataFrame({
        "exchange": ["SSE", "SSE"],
        "cal_date": ["20240102", "20240103"],
        "is_open": [True, False],
        "pretrade_date": ["20231229", "20240102"],
    })
    write_trade_cal(tmp_path, "SSE", df)
    with MetaStore(db_path) as store:
        store.load_trade_cal_from_parquet(tmp_path)
        row = store._conn.execute(
            "SELECT COUNT(*) FROM trade_cal WHERE exchange='SSE'"
        ).fetchone()
        assert row[0] == 2


def test_load_trade_cal_from_parquet_filters_exchanges(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    sse_df = pd.DataFrame({
        "exchange": ["SSE"],
        "cal_date": ["20240102"],
        "is_open": [True],
        "pretrade_date": ["20231229"],
    })
    cffex_df = pd.DataFrame({
        "exchange": ["CFFEX"],
        "cal_date": ["20240102"],
        "is_open": [True],
        "pretrade_date": ["20231229"],
    })
    write_trade_cal(tmp_path, "SSE", sse_df)
    write_trade_cal(tmp_path, "CFFEX", cffex_df)
    with MetaStore(db_path) as store:
        store.load_trade_cal_from_parquet(tmp_path, ["SSE"])
        exchanges = store._conn.execute(
            "SELECT DISTINCT exchange FROM trade_cal"
        ).fetchall()
    assert exchanges == [("SSE",)]


def test_get_trading_days(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    df = pd.DataFrame({
        "exchange": ["SSE"] * 5,
        "cal_date": [
            "20240102", "20240103", "20240104", "20240105", "20240106",
        ],
        "is_open": [True, False, True, False, True],
        "pretrade_date": [
            "20231229", "20240102", "20240102", "20240104", "20240104",
        ],
    })
    write_trade_cal(tmp_path, "SSE", df)
    with MetaStore(db_path) as store:
        store.load_trade_cal_from_parquet(tmp_path)
        days = store.get_trading_days("SSE", "20240101", "20240106")
    assert days == ["20240102", "20240104", "20240106"]


def test_get_trading_days_returns_empty_when_no_cal(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    with MetaStore(db_path) as store:
        days = store.get_trading_days("SSE", "20240101", "20240106")
    assert days == []


def test_get_trading_days_exchange_isolation(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    sse_df = pd.DataFrame({
        "exchange": ["SSE"],
        "cal_date": ["20240102"],
        "is_open": [True],
        "pretrade_date": ["20231229"],
    })
    szse_df = pd.DataFrame({
        "exchange": ["SZSE"],
        "cal_date": ["20240103"],
        "is_open": [True],
        "pretrade_date": ["20240102"],
    })
    write_trade_cal(tmp_path, "SSE", sse_df)
    write_trade_cal(tmp_path, "SZSE", szse_df)
    with MetaStore(db_path) as store:
        store.load_trade_cal_from_parquet(tmp_path)
        sse_days = store.get_trading_days("SSE", "20240101", "20240106")
        szse_days = store.get_trading_days("SZSE", "20240101", "20240106")
    assert sse_days == ["20240102"]
    assert szse_days == ["20240103"]


def test_is_trading_day_returns_true_for_open_day(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    df = pd.DataFrame({
        "exchange": ["SSE"],
        "cal_date": ["20240102"],
        "is_open": [True],
        "pretrade_date": ["20231229"],
    })
    write_trade_cal(tmp_path, "SSE", df)
    with MetaStore(db_path) as store:
        store.load_trade_cal_from_parquet(tmp_path)
        assert store.is_trading_day("SSE", "20240102") is True


def test_is_trading_day_returns_false_for_closed_day(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    df = pd.DataFrame({
        "exchange": ["SSE"],
        "cal_date": ["20240103"],
        "is_open": [False],
        "pretrade_date": ["20240102"],
    })
    write_trade_cal(tmp_path, "SSE", df)
    with MetaStore(db_path) as store:
        store.load_trade_cal_from_parquet(tmp_path)
        assert store.is_trading_day("SSE", "20240103") is False


def test_is_trading_day_returns_true_when_date_not_in_calendar(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    df = pd.DataFrame({
        "exchange": ["SSE"],
        "cal_date": ["20240102"],
        "is_open": [True],
        "pretrade_date": ["20231229"],
    })
    write_trade_cal(tmp_path, "SSE", df)
    with MetaStore(db_path) as store:
        store.load_trade_cal_from_parquet(tmp_path)
        # 2024-01-10 is not in the calendar — conservative default True
        assert store.is_trading_day("SSE", "20240110") is True


def test_is_trading_day_returns_true_when_no_calendar_loaded(tmp_path):
    db_path = tmp_path / "meta.duckdb"
    with MetaStore(db_path) as store:
        assert store.is_trading_day("SSE", "20240102") is True


def test_daily_partition_store_write_and_exists(tmp_path):
    from zer0share.storage import DailyPartitionStore

    store = DailyPartitionStore(tmp_path / "daily_kline")
    df = pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": ["20240102"]})
    assert store.exists("20240102") is False
    store.write("20240102", df)
    assert store.exists("20240102") is True
    assert (tmp_path / "daily_kline" / "date=20240102" / "data.parquet").exists()


def test_daily_partition_store_read(tmp_path):
    from zer0share.storage import DailyPartitionStore

    store = DailyPartitionStore(tmp_path / "daily_kline")
    df = pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": ["20240102"]})
    store.write("20240102", df)
    result = store.read("20240102")
    assert len(result) == 1
    assert result.iloc[0]["ts_code"] == "000001.SZ"


def test_daily_partition_store_read_missing_returns_empty(tmp_path):
    from zer0share.storage import DailyPartitionStore

    store = DailyPartitionStore(tmp_path / "daily_kline")
    assert store.read("20240102").empty


# --------------------------------------------------------------------------- #
# 日期列写入契约 (2026-11-01 缺陷回归: 全新分区裸落接口 dtype -> 逐分区漂移 ->
# 全表 glob 真物化 SchemaError; write() 路径此前完全无人守护)


def test_write_coerces_date_columns_to_string(tmp_path):
    """write() 全新分区: 接口返回 int 日期列 -> 落盘必须 String 'YYYYMMDD'。"""
    import pyarrow.parquet as pq
    from zer0share.storage import DailyPartitionStore

    store = DailyPartitionStore(tmp_path / "daily_kline")
    df = pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": [20261030],
                       "end_date": [20260930.0], "close": [10.5]})
    store.write("20261030", df)
    schema = pq.read_schema(tmp_path / "daily_kline" / "date=20261030" / "data.parquet")
    types = dict(zip(schema.names, [str(t) for t in schema.types]))
    # pyarrow >= 21 把 pandas 字符串列写成 large_string (语义同 string);
    # 断言值语义, 不锁死物理类型 —— 否则 pyarrow 升级就假红。
    assert types["trade_date"] in ("string", "large_string")
    assert types["end_date"] in ("string", "large_string")
    assert types["close"] == "double"
    assert store.read("20261030").iloc[0]["trade_date"] == "20261030"


def test_merge_coerces_date_columns_on_fresh_partition(tmp_path):
    from zer0share.storage import DailyPartitionStore

    store = DailyPartitionStore(tmp_path / "moneyflow")
    df = pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": [20261030], "net_mf": [1.0]})
    store.merge(df, date_col="trade_date", keys=["ts_code", "trade_date"], name="mf")
    got = store.read("20261030")
    assert got.iloc[0]["trade_date"] == "20261030"
    # pandas 3.x 读出字符串列的 dtype 名叫 `str` (旧版 `object`) —— 断言语义不是名字
    assert str(got["trade_date"].dtype) in ("object", "str", "string")


def test_coerce_date_dtypes_never_touches_non_date_values(tmp_path):
    """列名像日期但值不是日期 -> 原样保留 (不得篡改业务数据)。"""
    from zer0share.storage import coerce_date_dtypes

    df = pd.DataFrame({"end_date": ["not-a-date"], "trade_date": [20261030],
                       "roe_dt": [0.15], "netprofit_yoy": [12.3]})
    out = coerce_date_dtypes(df)
    assert out["end_date"].tolist() == ["not-a-date"]
    assert out["trade_date"].tolist() == ["20261030"]
    assert str(out["roe_dt"].dtype) == "float64"
    assert str(out["netprofit_yoy"].dtype) == "float64"


def test_coerce_date_dtypes_handles_iso_and_null(tmp_path):
    from zer0share.storage import coerce_date_dtypes

    out = coerce_date_dtypes(pd.DataFrame({"trade_date": ["2026-10-30"], "ann_date": [None]}))
    assert out["trade_date"].tolist() == ["20261030"]
    assert out["ann_date"].tolist() == [None]


def test_snapshot_store_write_and_read(tmp_path):
    from zer0share.storage import SnapshotStore

    store = SnapshotStore(tmp_path / "basic" / "data.parquet")
    df = pd.DataFrame({"ts_code": ["000001.SZ"], "name": ["平安银行"]})
    store.write(df)
    result = store.read()
    assert len(result) == 1
    assert result.iloc[0]["name"] == "平安银行"


def test_snapshot_store_read_missing_returns_empty(tmp_path):
    from zer0share.storage import SnapshotStore

    store = SnapshotStore(tmp_path / "basic" / "data.parquet")
    assert store.read().empty


def test_index_weight_store_write_and_exists(tmp_path):
    from zer0share.storage import IndexWeightStore

    store = IndexWeightStore(tmp_path / "index_weight")
    df = pd.DataFrame({"index_code": ["399300.SZ"], "con_code": ["000001.SZ"], "weight": [1.0]})
    assert store.exists("399300.SZ", "20240102") is False
    store.write("399300.SZ", "20240102", df)
    assert store.exists("399300.SZ", "20240102") is True
    assert (tmp_path / "index_weight" / "index_code=399300.SZ" / "date=20240102" / "data.parquet").exists()


def test_bulk_ckpt_roundtrip_and_window_invalidation(tmp_path):
    """kind=stock 按股断点: 同 win_start 续读, 窗口推进后自动失效, clear 即清。"""
    with MetaStore(tmp_path / "meta.duckdb") as store:
        assert store.get_bulk_ckpt("balancesheet", "20260101", "20261112") == 0
        store.set_bulk_ckpt("balancesheet", "20260101", "20261112", 261)
        # end 每天在滚 (end=today), 只按 win_start 匹配 —— 不同 end 仍命中
        assert store.get_bulk_ckpt("balancesheet", "20260101", "20261113") == 261
        # 游标推进 (win_start 变) -> 旧检查点作废
        assert store.get_bulk_ckpt("balancesheet", "20260930", "20261113") == 0
        store.clear_bulk_ckpt("balancesheet")
        assert store.get_bulk_ckpt("balancesheet", "20260101", "20261112") == 0
        # 重设覆盖同键 (PRIMARY KEY upsert)
        store.set_bulk_ckpt("balancesheet", "20260101", "20261112", 500)
        assert store.get_bulk_ckpt("balancesheet", "20260101", "20261112") == 500


def test_bulk_ckpt_survives_reopen(tmp_path):
    """检查点必须跨进程持久 (sync 每晚是新进程)。"""
    fp = tmp_path / "meta.duckdb"
    with MetaStore(fp) as store:
        store.set_bulk_ckpt("income", "20250101", "20261112", 4321)
    with MetaStore(fp) as store:
        assert store.get_bulk_ckpt("income", "20250101", "20261112") == 4321
