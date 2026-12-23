"""t372: full_stock 周更表增量化 (fina_indicator / stk_rewards)。

覆盖 DESIGN_T372_FINANCIAL_WEEKLY_INCREMENTAL.md §4 验收 1a-1d:
  a. 增量模式请求参数含 start_date/end_date 且窗口 = cursor-lookback ~ today;
  b. last_full_scan 超期/缺失 → 自动升级全史; 全史成功收尾后 last_full_scan 更新;
  c. --full-scan (FULL_SCAN_FORCE) 强制全史;
  d. 增量 merge 走既有 schema 对齐, 旧分区旧行不丢列。
另: 增量轮 0 行 = 披露驻留 (不 bump 零进度, 游标钳到窗口起点-1)。
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from zer0share.catalog import FINA_INDICATOR_SPEC
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync import SyncRuntime
from zer0share.sync import _batch as B
from zer0share.sync._batch import BatchSyncJob, incr_window, should_full_scan
from zer0share.trading_calendar import TradingCalendar

# 六元组 registry 条目 (与 _batch_jobs.BATCH_TABLES 生产配置同形)
FINA_REGISTRY = ("full_stock", {}, "end_date", None, 100, "incremental")


def _runtime(tmp_path, days):
    meta = MetaStore(tmp_path / "meta.duckdb")
    cal_dir = tmp_path / "stock" / "trade_cal" / "exchange=SSE"
    cal_dir.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame({
        "exchange": ["SSE"] * len(days),
        "cal_date": days,
        "is_open": [True] * len(days),
        "pretrade_date": [days[0]] * len(days),
    })
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False),
                   cal_dir / "data.parquet")
    cal = TradingCalendar(meta, today_fn=lambda: days[-1])
    cal.load_from_parquet(tmp_path, ["SSE"])
    return SyncRuntime(calendar=cal, notifier=MagicMock(), meta=meta), meta


def _fina_job(tmp_path, rt, pro, **kw):
    store = DailyPartitionStore(tmp_path / "stock" / "fina_indicator")
    return BatchSyncJob(table_name="fina_indicator", spec=FINA_INDICATOR_SPEC,
                        pro=pro, store=store, kind="full_stock",
                        api_name="fina_indicator", date_col="end_date",
                        page_size=100, codes=["000001.SZ"], **kw)


def _rows(end="20260930"):
    return pd.DataFrame({
        "ts_code": ["000001.SZ"], "end_date": [end], "roe": [1.0],
    })


# ---------------------------------------------------------------- 纯函数
def test_incr_window_lookback():
    assert incr_window("20261220", "20261227", 400) == ("20251115", "20261227")
    # 游标为空 → 窗口从 1970 起 (增量自动退化全史)
    assert incr_window(None, "20261227")[0] == "19700101"


def test_should_full_scan_rules():
    assert should_full_scan(None, "20261227") is True, "从未全史必须全史"
    assert should_full_scan("20261201", "20261227", 90) is False
    assert should_full_scan("20260901", "20261227", 90) is True, "超期升级"


# ---------------------------------------------------------------- 1a 增量窗口
def test_incremental_mode_passes_window_params(tmp_path, monkeypatch):
    """增量轮: 逐股请求带 start_date/end_date, 窗口 = cursor-400d ~ today。"""
    monkeypatch.setattr(B, "INCR_LOOKBACK_DAYS", 400)
    monkeypatch.setattr(B, "FULL_SCAN_FORCE", False)
    days = ["20261222", "20261223"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("fina_indicator", "20261220")
    meta.set_full_scan("fina_indicator", "20261213")   # 14 天前全史 → 走增量

    pro = MagicMock()
    pro.fina_indicator.return_value = _rows()
    job = _fina_job(tmp_path, rt, pro)
    # 模拟生产 registry 六元组
    job.incr_mode = True
    job.run(rt)

    calls = [c for c in pro.fina_indicator.call_args_list]
    assert calls, "增量轮必须发请求"
    first = calls[0][1]
    assert first["ts_code"] == "000001.SZ"
    assert first["start_date"] == "20251115", "窗口起点 = cursor-400d"
    assert first["end_date"] == "20261223", "窗口终点 = today"
    # 窗口内 ≤2 期 → 单页 <100 行, 不翻页 (无 offset)
    assert "offset" not in first
    meta.close()


def test_incremental_zero_rows_is_dormant_not_zero_progress(tmp_path, monkeypatch):
    """增量轮 0 行 = 披露驻留: 不 bump 零进度, 游标钳到窗口起点-1。"""
    monkeypatch.setattr(B, "INCR_LOOKBACK_DAYS", 400)
    monkeypatch.setattr(B, "FULL_SCAN_FORCE", False)
    days = ["20261222", "20261223"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("fina_indicator", "20261220")
    meta.set_full_scan("fina_indicator", "20261213")

    pro = MagicMock()
    pro.fina_indicator.return_value = pd.DataFrame()
    job = _fina_job(tmp_path, rt, pro)
    job.incr_mode = True
    job.run(rt)

    assert meta.query_zero_progress("fina_indicator") == 0
    assert rt.notifier.send.call_count == 0, "驻留不该推告警"
    # 钳制只前进不后退 (update_last_date 语义): 游标 20261220 在窗口内且
    # 磁盘有 20260930 报告期数据, 无需回退; 关键是没被推到 today 越过窗口。
    assert meta.get_last_date("fina_indicator") == "20261220"
    meta.close()


# ---------------------------------------------------------------- 1b 全史兜底
def test_missing_full_scan_upgrades_to_full(tmp_path, monkeypatch):
    """last_full_scan 缺失 → 自动升级全史 (请求不带窗口), 收尾写记账。"""
    monkeypatch.setattr(B, "FULL_SCAN_FORCE", False)
    days = ["20261222", "20261223"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("fina_indicator", "20261220")

    pro = MagicMock()
    pro.fina_indicator.return_value = _rows()
    job = _fina_job(tmp_path, rt, pro)
    job.incr_mode = True
    job.run(rt)

    first = pro.fina_indicator.call_args_list[0][1]
    assert "start_date" not in first and "end_date" not in first, \
        "全史模式不传窗口 (t210: 公告日新行挂旧报告期)"
    assert meta.get_full_scan("fina_indicator") == "20261223", \
        "全史成功收尾必须写 last_full_scan"
    meta.close()


def test_stale_full_scan_upgrades_to_full(tmp_path, monkeypatch):
    monkeypatch.setattr(B, "FULL_SCAN_FORCE", False)
    monkeypatch.setattr(B, "FULL_SCAN_INTERVAL_DAYS", 90)
    days = ["20261222", "20261223"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("fina_indicator", "20261220")
    meta.set_full_scan("fina_indicator", "20260901")   # >90 天前

    pro = MagicMock()
    pro.fina_indicator.return_value = _rows()
    job = _fina_job(tmp_path, rt, pro)
    job.incr_mode = True
    job.run(rt)

    first = pro.fina_indicator.call_args_list[0][1]
    assert "start_date" not in first, "超期必须升级全史"
    assert meta.get_full_scan("fina_indicator") == "20261223"
    meta.close()


def test_full_scan_not_recorded_on_incremental_round(tmp_path, monkeypatch):
    """增量轮成功不写 last_full_scan (锚只由全史轮移动)。"""
    monkeypatch.setattr(B, "FULL_SCAN_FORCE", False)
    days = ["20261222", "20261223"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("fina_indicator", "20261220")
    meta.set_full_scan("fina_indicator", "20261213")

    pro = MagicMock()
    pro.fina_indicator.return_value = _rows()
    job = _fina_job(tmp_path, rt, pro)
    job.incr_mode = True
    job.run(rt)

    assert meta.get_full_scan("fina_indicator") == "20261213", "增量轮不动锚"
    meta.close()


# ---------------------------------------------------------------- 1c 强制全史
def test_force_full_scan_overrides_fresh_anchor(tmp_path, monkeypatch):
    monkeypatch.setattr(B, "FULL_SCAN_FORCE", True)
    days = ["20261222", "20261223"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("fina_indicator", "20261220")
    meta.set_full_scan("fina_indicator", "20261222")   # 锚很新也不走增量

    pro = MagicMock()
    pro.fina_indicator.return_value = _rows()
    job = _fina_job(tmp_path, rt, pro)
    job.incr_mode = True
    job.run(rt)

    first = pro.fina_indicator.call_args_list[0][1]
    assert "start_date" not in first, "--full-scan 必须全史"
    meta.close()


# ---------------------------------------------------------------- 1d schema 回归
def test_incremental_merge_keeps_old_columns(tmp_path, monkeypatch):
    """增量轮 merge 进既有分区: 旧行旧列不丢 (schema 对齐回归)。"""
    monkeypatch.setattr(B, "FULL_SCAN_FORCE", False)
    days = ["20261222", "20261223"]
    rt, meta = _runtime(tmp_path, days)
    meta.update_last_date("fina_indicator", "20261220")
    meta.set_full_scan("fina_indicator", "20261213")

    store = DailyPartitionStore(tmp_path / "stock" / "fina_indicator")
    # 既有分区: 旧行带 roe+op_qoq 两列
    old = pd.DataFrame({"ts_code": ["000002.SZ"], "end_date": ["20260930"],
                        "roe": [2.0], "op_qoq": [5.0]})
    store.merge(old, date_col="end_date", name="fina_indicator")

    # 增量轮: 新数据列集相同, 另一只股
    pro = MagicMock()
    pro.fina_indicator.return_value = pd.DataFrame({
        "ts_code": ["000001.SZ"], "end_date": ["20260930"],
        "roe": [1.0], "op_qoq": [3.0]})
    job = BatchSyncJob(table_name="fina_indicator", spec=FINA_INDICATOR_SPEC,
                       pro=pro, store=store, kind="full_stock",
                       api_name="fina_indicator", date_col="end_date",
                       page_size=100, codes=["000001.SZ"])
    job.incr_mode = True
    job.run(rt)

    out = pq.read_table(tmp_path / "stock" / "fina_indicator" /
                        "date=20260930" / "data.parquet").to_pandas()
    assert set(out["ts_code"]) == {"000001.SZ", "000002.SZ"}, "旧行不能被覆盖丢"
    assert "op_qoq" in out.columns
    assert float(out.loc[out.ts_code == "000002.SZ", "op_qoq"].iloc[0]) == 5.0
    meta.close()


# ---------------------------------------------------------------- 向后兼容
def test_registry_shapes_parse():
    """五元组 (stk_rewards) 与六元组 (fina_indicator) 共存;
    build_batch_jobs 的 entry[5] 解析: 六元组 → incremental, 五元组 → None。"""
    from zer0share.sync._batch_jobs import BATCH_TABLES
    fin = BATCH_TABLES["fina_indicator"]
    rew = BATCH_TABLES["stk_rewards"]
    assert fin[5] == "incremental"
    assert (rew[5] if len(rew) > 5 else None) is None
    assert fin[4] == 100, "page_size 不动 (上游硬上限, t213)"


def test_meta_store_full_scan_roundtrip(tmp_path):
    meta = MetaStore(tmp_path / "m.duckdb")
    assert meta.get_full_scan("fina_indicator") is None
    meta.set_full_scan("fina_indicator", "20261227")
    assert meta.get_full_scan("fina_indicator") == "20261227"
    meta.set_full_scan("fina_indicator", "20270328")   # upsert
    assert meta.get_full_scan("fina_indicator") == "20270328"
    meta.close()
