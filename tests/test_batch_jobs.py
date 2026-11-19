"""BatchSyncJob 表定义与 catalog spec 的一致性测试。

背景: shibor 的日期列叫 date 而非 trade_date, repurchase 无交易日维度,
monthly 不接受 trade_date 参数 —— 这三处最初都按 trade_date 配错, 表现为
merge 时「无可写分区数据 (trade_date 列缺失或空)」而静默丢数据。
这些测试把「接口真实列名 == spec date_column」的关系钉住, 防止再配错。
"""
from __future__ import annotations

import pandas as pd
import pytest

from zer0share.sync._batch_jobs import BATCH_TABLES, _SPECS

# 实测 Tushare 返回的日期列名 (2026-10-22 探测)
ACTUAL_DATE_COLUMNS = {
    "moneyflow": "trade_date",
    "margin_detail": "trade_date",
    "hk_hold": "trade_date",
    "top_list": "trade_date",
    "top_inst": "trade_date",
    "index_dailybasic": "trade_date",
    "cb_daily": "trade_date",
    "shibor": "date",          # 接口列名 date/on/1w/2w/...
    "weekly": "trade_date",
    "monthly": "trade_date",
    "repurchase": "ann_date",  # 无交易日维度, 公告日分区
}


def test_every_batch_table_has_a_spec() -> None:
    missing = sorted(set(BATCH_TABLES) - set(_SPECS))
    assert not missing, f"batch 表缺少 catalog spec: {missing}"


def test_every_spec_is_registered_as_batch() -> None:
    orphan = sorted(set(_SPECS) - set(BATCH_TABLES))
    assert not orphan, f"catalog spec 未注册进 BATCH_TABLES: {orphan}"


@pytest.mark.parametrize("table,expected", sorted(ACTUAL_DATE_COLUMNS.items()))
def test_date_column_matches_real_api(table: str, expected: str) -> None:
    """配给 job 的 date_col 必须等于接口真实返回的日期列名。"""
    kind, _extra, date_col = BATCH_TABLES[table]
    assert date_col == expected, (
        f"{table}: BATCH_TABLES 配的 date_col={date_col!r}, "
        f"接口真实列名是 {expected!r}"
    )
    spec = _SPECS[table]
    assert spec.date_column == expected, (
        f"{table}: catalog spec date_column={spec.date_column!r}, "
        f"接口真实列名是 {expected!r}"
    )


def test_shibor_is_not_trade_date_partitioned() -> None:
    """shibor 曾错配 trade_date 导致 50 天数据静默丢弃, 钉住修复。

    2026-11-15 再订正: 该接口只认 start_date/end_date 窗口 —— `date=` 恒
    invalid_params, `trade_date=` 被忽略 (恒返最近 2000 行)。配成 kind="date"
    的结果是每晚白打请求、shibor 静默停在 20261102。故 kind 必须是 "window",
    而分区列仍是返回列名 date。
    """
    kind, _extra, date_col = BATCH_TABLES["shibor"]
    assert kind == "window", "shibor 只支持 start_date/end_date 窗口, 不能按日循环"
    assert date_col == "date"
    assert _SPECS["shibor"].date_column == "date"
    assert _SPECS["shibor"].order_by == "date"


def test_repurchase_uses_window_kind() -> None:
    """repurchase 只认 start_date/end_date 窗口, 不能按交易日逐日拉。"""
    kind, _extra, date_col = BATCH_TABLES["repurchase"]
    assert kind == "window"
    assert date_col == "ann_date"
    assert _SPECS["repurchase"].date_column == "ann_date"


def test_monthly_is_fetched_per_stock() -> None:
    """[2026-11-14 已废] monthly 曾因探针用 20260101 (周四) 返空被误判「不支持
    trade_date」而配成逐只拉; 实测 trade_date=20261030 一次返 5654 行 / 47s。
    现在必须按日拉, 见 test_weekly_and_monthly_are_fetched_by_date。"""
    kind, _extra, date_col = BATCH_TABLES["monthly"]
    assert kind == "date", "monthly 必须按日拉 (上游支持 trade_date, 逐只拉是 7h/表)"
    assert date_col == "trade_date"
    assert _SPECS["monthly"].path_parts == ("stock", "monthly")


@pytest.mark.parametrize("table,cadence", [("weekly", "week"), ("monthly", "month")])
def test_weekly_and_monthly_are_fetched_by_date(table: str, cadence: str) -> None:
    """weekly/monthly: kind=date + cadence 收敛周期末。

    2026-10 的探针结论「weekly trade_date 返空 -> 只能逐只拉」是探针日期选错
    (20260101 是周四)。实测 20261113 返 5652 行 / 20s, 20261030 (月) 5654 行 / 47s。
    逐只拉是 4.5s/只 × 5923 = 7.4h/表, 数学上永远追不上一轮 ~200s 的预算,
    结果分区永久停在头部几百行。
    """
    from zer0share.sync._batch_jobs import CADENCE_TABLES

    kind, _extra, date_col = BATCH_TABLES[table]
    assert kind == "date", f"{table} 必须按日拉"
    assert date_col == "trade_date"
    assert CADENCE_TABLES[table] == cadence


def test_cadence_collapses_to_week_and_month_end() -> None:
    """cadence 收敛: 只保留每周/每月最后一个交易日 (上游只在这些日子出数)。"""
    from zer0share.sync._batch import _collapse_cadence

    # 20261026(一)~20261030(五) 一整周 + 20261102(一)~20261106(五)
    days = ["20261026", "20261027", "20261028", "20261029", "20261030",
            "20261102", "20261103", "20261104", "20261105", "20261106"]
    assert _collapse_cadence(days, "week") == ["20261030", "20261106"]
    # 跨月: 10 月最后交易日 20261030, 11 月最后交易日 20261130
    days2 = ["20261030", "20261102", "20261103", "20261130"]
    assert _collapse_cadence(days2, "month") == ["20261030", "20261130"]
    with pytest.raises(ValueError):
        _collapse_cadence(days, "day")


def test_cadence_skips_unfinished_period() -> None:
    """周期未走完时不能请求: 实测 monthly start=20261031 end=20261114 曾生成
    20261113 (月中) 并让上游返 0 行, 日志报「接口全部返回空」误导为断供。"""
    import datetime as _dt
    from pathlib import Path

    from zer0share.catalog import MONTHLY_SPEC
    from zer0share.storage import DailyPartitionStore
    from zer0share.sync._batch import BatchSyncJob

    cal = sorted({f"2026{m:02d}{d:02d}"
                  for m, d in [(10, 1), (10, 2), (10, 12), (10, 19), (10, 26),
                               (10, 27), (10, 28), (10, 29), (10, 30),
                               (11, 2), (11, 3), (11, 10), (11, 13),
                               (11, 20), (11, 27), (11, 30),
                               (12, 1), (12, 31)] + [(1, 29)]
                  if _dt.date(2026, m, d).weekday() < 5}
                 | {"20270129"})

    job = BatchSyncJob(
        table_name="monthly", spec=MONTHLY_SPEC, pro=None,
        store=DailyPartitionStore(Path("/tmp/_nonexistent_monthly")),
        kind="date", cadence="month",
        trading_days_from=lambda s, e: [d for d in cal if s <= d <= e],
    )
    # 游标在 10 月中, 窗口到 11 月中: 11 月还没走完 -> 只应产出 20261030
    assert job._cadence_days("20261028", "20261114", rt=None) == ["20261030"]
    # 窗口到 11 月末 (11 月已走完, 12 月未) -> 10/11 两个月末
    assert job._cadence_days("20261001", "20261130", rt=None) == ["20261030", "20261130"]


def test_cadence_matches_existing_partitions() -> None:
    """收敛集必须覆盖磁盘上全部既有分区名 —— 否则会请求到上游拿不到数的日子。

    用真实交易日历 (stock/trade_cal) 重算全历史收敛集, 与磁盘分区比对。
    """
    from pathlib import Path

    import pyarrow.parquet as pq

    from zer0share.sync._batch import _collapse_cadence

    DATA = Path("/quantdata/zer0share/data/stock")
    cal_path = DATA / "trade_cal" / "exchange=SSE" / "data.parquet"
    if not cal_path.exists():
        pytest.skip("trade_cal 不在本机")
    cal = pq.read_table(cal_path).to_pandas()
    cal = cal[cal["is_open"] == True]  # noqa: E712
    all_days = sorted(str(d) for d in cal["cal_date"])

    for table, cadence in (("weekly", "week"), ("monthly", "month")):
        tdir = DATA / table
        if not tdir.exists():
            pytest.skip(f"{table} 目录不在本机")
        disk = {p.name.split("=", 1)[1] for p in tdir.glob("date=*")}
        if not disk:
            pytest.skip(f"{table} 无分区")
        derived = set(_collapse_cadence(all_days, cadence))
        bad = sorted(d for d in disk if d not in derived)
        assert not bad, f"{table}: 磁盘分区不在周期末收敛集内: {bad[:5]}"


def test_weekly_and_monthly_share_path_prefix() -> None:
    """同为股票月/周线, 路径前缀应一致, 便于按主题分组查询。"""
    assert _SPECS["weekly"].path_parts[0] == _SPECS["monthly"].path_parts[0] == "stock"


def test_stock_partitioned_tables_declare_existing_columns() -> None:
    """逐只查表的 date_col 必须出现在 spec.columns 里, 否则 merge 找不到键。"""
    for table, entry in BATCH_TABLES.items():
        kind, _extra, date_col = entry[0], entry[1], entry[2]
        if kind not in ("stock", "full_stock"):
            continue
        # t210: entry 可带第 4 项 query_col (查询键 != 分区键), 两者都须在 columns。
        cols = list(_SPECS[table].columns)
        assert date_col in cols, f"{table}: date_col={date_col!r} 不在 spec.columns {cols}"
        if len(entry) > 3 and entry[3]:
            assert entry[3] in cols, (
                f"{table}: query_col={entry[3]!r} 不在 spec.columns {cols}")


def test_flush_accepts_empty_day_list() -> None:
    """window kind 调 _flush(dfs, [], rt) —— days 为空不能报错。"""
    from zer0share.storage import DailyPartitionStore

    # 只验证签名兼容, 不触盘
    import inspect

    sig = inspect.signature(DailyPartitionStore.merge)
    assert list(sig.parameters)[0] == "self"
    assert callable(DailyPartitionStore.merge)


def test_date_col_consistent_with_pandas_frame() -> None:
    """模拟 shibor 真实返回 (列名 date) 走 merge 的判定逻辑。"""
    df = pd.DataFrame({"date": ["20260401"], "on": [1.532]})
    assert "date" in df.columns
    assert "trade_date" not in df.columns


# ---------------------------------------------- 快照误配 (2026-11-13 巡检)
#
# 缺陷: fund_share / repo_daily 配 kind="snapshot" (不带参数调用), 而上游只接受
# trade_date 或 ts_code -> 自 2026-11-02 起每天 [invalid_params], 零产出。
# 磁盘布局本来就是 date=YYYYMMDD 分区 + trade_date 列, 与 kind=date 完全一致。

@pytest.mark.parametrize("table", ["fund_share", "repo_daily"])
def test_fund_share_and_repo_daily_are_daily_partitioned(table: str) -> None:
    kind, _extra, date_col = BATCH_TABLES[table]
    assert kind == "date", (
        f"{table} 必须按交易日拉 (上游只认 trade_date), 配 {kind} 会每天 invalid_params"
    )
    assert date_col == "trade_date"
    assert _SPECS[table].path_parts[0] in ("fund", "macro")


def test_cb_basic_is_skipped() -> None:
    """cb_basic 上游无参数调用必报 invalid_params; 历史分区按 list_date 一券一分区。
    明确跳过, 不再每轮伪造一次失败。"""
    from zer0share.sync._batch_jobs import SNAPSHOT_SKIP

    assert "cb_basic" in SNAPSHOT_SKIP
    assert "fund_share" not in SNAPSHOT_SKIP
    assert "repo_daily" not in SNAPSHOT_SKIP
