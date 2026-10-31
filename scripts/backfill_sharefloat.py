"""backfill share_float 缺失/被截断分区 (全历史 2016-01 ~ 今日).

两个缺陷叠加 (2026-11-01 探针实测):
  1) 旧 fetch_share_float 不走 offset 翻页, 接口单次封顶 6000 —— 解禁高峰日真实
     行数 11k~28k (20250922 全量翻页 = 26,379 行), 本地 24 个分区正好卡在 6000、
     无一超过 = **静默截断**。稀疏事件被截断会系统性扭曲事件研究。
  2) 2025-06 后大量交易日分区根本不存在 (探针: UPSTREAM_HAS_BUT_LOCAL_MISSING 231
     天 / 2025-06~2026-07, 单日最高 20,000+ 行)。上游有、本地无 = "数据缺口"。

本脚本: 逐交易日整日重取 (fetcher 已修翻页), 覆写写回。
  - 取哪些天: 交易日历 ∩ (无分区 ∪ 本地行数 >= 6000)。>=6000 保守地包含"恰好
    6000 行"的真值日 —— 整日覆写幂等, 多取无害。
  - REPLACE_WHOLE_DAY: share_float 同一天同一 ts_code 可有多行 (不同限售批次),
    按 (ts_code, float_date) 去重会删真实记录 -> 必须整日覆写。
  - 上游确认 0 行的日子: 不落分区, 记 _confirmed_empty.json, 下次跳过。
  - token 从 config/settings.toml 读, 不硬编码。

用法: /miniconda3/envs/quant/bin/python scripts/backfill_sharefloat.py [--dry-run]
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_all as BA  # noqa: E402
from backfill_all import TOKEN, MAIN_URL, log, merge_partition, update_meta  # noqa: E402

# 不改上游文件 (每日 cron 共用), 只在本进程注册。
BA.PART["share_float"] = ("stock", "share_float")
BA.REPLACE_WHOLE_DAY.add("share_float")

import tushare as ts  # noqa: F401  (backfill_all 已用; 此处仅保持一致)
from zer0share.fetcher import TushareFetcher

FETCHER = TushareFetcher(TOKEN, MAIN_URL)

TBL = Path("/quantdata/zer0share/data/stock/share_float")
EMPTY_MARK = TBL / "_confirmed_empty.json"
CAP = 6000  # 旧接口单次封顶 —— 本地正好 6000 行的分区一律视为可疑重取


def target_days() -> list[str]:
    con = duckdb.connect("/quantdata/zer0share/db/meta.duckdb", read_only=True)
    today = _dt.date.today().strftime("%Y-%m-%d")
    cal = con.execute(
        "SELECT DISTINCT cal_date FROM trade_cal "
        "WHERE exchange='SSE' AND is_open=1 AND cal_date >= DATE '2016-01-01' "
        f"AND cal_date <= DATE '{today}' "
        "ORDER BY cal_date").fetchall()
    con.close()

    def norm(d):
        return d.strftime("%Y%m%d") if hasattr(d, "strftime") else str(d).replace("-", "")

    have: dict[str, int] = {}
    for p in TBL.glob("date=*/data.parquet"):
        d = p.parent.name.split("=")[1]
        try:
            import pyarrow.parquet as pq
            have[d] = pq.ParquetFile(p).metadata.num_rows
        except Exception:
            have[d] = -1
    empty = set(json.loads(EMPTY_MARK.read_text())) if EMPTY_MARK.exists() else set()
    return [norm(d) for (d,) in cal
            if norm(d) not in empty and (norm(d) not in have or have[norm(d)] >= CAP)]


def fetch_day(d: str) -> pd.DataFrame | None:
    for attempt in range(3):
        try:
            # fetcher 已修: 内部 _fetch_paged 按 6000 封顶翻页到取不满
            df = FETCHER.fetch_share_float(d)
            return df.drop_duplicates() if df is not None and len(df) else df
        except Exception as e:
            log(f"share_float {d} attempt{attempt+1} err: {str(e)[:100]}")
            time.sleep(2 * (attempt + 1))
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    days = target_days()
    log(f"share_float target days: {len(days)}"
        + (f" ({days[0]}..{days[-1]})" if days else ""))
    if args.dry_run:
        return 0
    ok = empty = fail = trunc_fixed = 0
    last_ok = None
    empty_days: list[str] = []
    t0 = time.time()
    for k, d in enumerate(days):
        old = 0
        p = TBL / f"date={d}" / "data.parquet"
        if p.exists():
            try:
                import pyarrow.parquet as pq
                old = pq.ParquetFile(p).metadata.num_rows
            except Exception:
                old = 0
        df = fetch_day(d)
        if df is None:
            fail += 1
            continue
        if len(df) == 0:
            empty += 1
            empty_days.append(d)
            last_ok = d
            continue
        if old >= CAP and len(df) > old:
            trunc_fixed += 1
        merge_partition("share_float", df, "float_date")
        ok += 1
        last_ok = d
        if (k + 1) % 50 == 0:
            log(f"progress {k+1}/{len(days)} ok={ok} empty={empty} fail={fail} "
                f"trunc_fixed={trunc_fixed} elapsed={time.time()-t0:.0f}s")
        time.sleep(0.15)
    if empty_days:
        prev = set(json.loads(EMPTY_MARK.read_text())) if EMPTY_MARK.exists() else set()
        EMPTY_MARK.write_text(json.dumps(sorted(prev | set(empty_days))))
    if last_ok:
        update_meta("share_float", last_ok)
    log(f"DONE ok={ok} empty={empty} fail={fail} trunc_fixed={trunc_fixed} "
        f"elapsed={time.time()-t0:.0f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
