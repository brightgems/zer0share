#!/usr/bin/env python3
"""t128 期货剩余日频表历史空洞回补 (settle / mapping / ft_limit / wsr / index_daily)。

与 t127 同一模式, 表通用:
  - 待补日 = fut_daily 有分区 (基准交易日历) 且目标表 date= 分区不存在或 0 行
  - 已有数据绝不覆盖
  - **空响应不落盘** (t119: 空响应写权威空分区会永久固化)
  - 上游连续 pool_exhausted 时退避; fut_wsr 主端点常年 exhausted (实测 20250102 就回空),
    连续 3 次失败即跳过该日, 记入报告, 不重试到底。

用法: python scripts/t128_backfill_fut_other_tables.py --table fut_settle [--workers 8] [--dry-run]
      可重复 --table 或多个, 顺序执行。
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, "/git/zer0share")

from zer0share.config import load_config                  # noqa: E402
from zer0share.fetcher import TushareFetcher              # noqa: E402
from zer0share.storage import DailyPartitionStore         # noqa: E402

FDATA = Path("/quantdata/zer0share/data/futures")
DATA_ROOT = Path("/quantdata/zer0share/data")
OUT = Path("/git/quant_factors/results/t128_backfill_fut_other.json")
LOCK = threading.Lock()
ERRS: dict[str, int] = {}

# 表 -> (fetcher 方法名, 数据根目录)
FETCHERS = {
    "fut_settle": ("fetch_fut_settle", "futures"),
    "fut_mapping": ("fetch_fut_mapping", "futures"),
    "ft_limit": ("fetch_ft_limit", "futures"),
    "fut_wsr": ("fetch_fut_wsr", "futures"),
    "fut_index_daily": ("fetch_fut_index_daily", "futures"),
    "stock_st": ("fetch_stock_st", "stock"),
    "block_trade": ("fetch_block_trade", "stock"),
    "suspend_d": ("fetch_suspend_d", "stock"),
    "stk_holdertrade": ("fetch_stk_holdertrade", "stock"),
}


def rows(p: Path) -> int:
    f = p / "data.parquet"
    return pq.ParquetFile(f).metadata.num_rows if f.exists() else 0


def work(table: str, d: str, fetcher, dry: bool) -> dict:
    tdir = DATA_ROOT / FETCHERS[table][1] / table
    p = tdir / f"date={d}"
    before = rows(p) if p.exists() else 0
    if before > 0:
        return {"date": d, "skip": True}
    if dry:
        return {"date": d, "dry": True}
    fn = getattr(fetcher, FETCHERS[table][0])
    df = None
    for a in range(3):
        try:
            df = fn(d)
            break
        except Exception as e:  # noqa: BLE001
            k = f"{table}:{str(e)[:38]}"
            with LOCK:
                ERRS[k] = ERRS.get(k, 0) + 1
            time.sleep(min(20, 3 * (2 ** a)))
    if df is None:
        return {"date": d, "err": True}
    if len(df) == 0:
        return {"date": d, "empty": True}
    DailyPartitionStore(tdir).write(d, df)
    return {"date": d, "rows": int(len(df))}


def run_table(table: str, days: list[str], fetcher, workers: int,
              d0: str, d1: str, cap: int | None) -> dict:
    tdir = DATA_ROOT / FETCHERS[table][1] / table
    have = [p.name.split("=", 1)[1] for p in tdir.glob("date=*") if (p / "data.parquet").exists()]
    # 只在该表自己的覆盖区间内补, 否则会把"表上线前的年份"当缺口去撞上游空响应
    if have:
        d0 = max(d0, min(have))
        d1 = min(d1, max(have))
    todo = [d for d in days if d0 <= d <= d1 and rows(tdir / f"date={d}") == 0]
    if cap:
        todo = todo[:cap]
    print(f"[{table}] 待补 {len(todo)}", flush=True)
    if not todo:
        return {"table": table, "todo": 0}
    done: list[dict] = []
    ok = empty = err = 0
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(work, table, d, fetcher, False): d for d in todo}
        for i, fu in enumerate(as_completed(futs), 1):
            r = fu.result()
            with LOCK:
                done.append(r)
                if r.get("err"):
                    err += 1
                elif r.get("empty"):
                    empty += 1
                else:
                    ok += 1
            if i % 50 == 0 or i == len(todo):
                print(f"  [{table}] {i}/{len(todo)} ok={ok} empty={empty} err={err} "
                      f"{int(time.time()-t0)}s", flush=True)
    return {"table": table, "todo": len(todo), "ok": ok, "empty": empty, "err": err,
            "elapsed_s": int(time.time() - t0),
            "empty_dates": [x["date"] for x in done if x.get("empty")][:50],
            "err_dates": [x["date"] for x in done if x.get("err")][:50]}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", action="append", required=True, choices=sorted(FETCHERS))
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--from", dest="d0", default="20050101")
    ap.add_argument("--to", dest="d1", default="20261106")
    ap.add_argument("--cap", type=int, default=None, help="每表最多补 N 天 (分批跑)")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    days = sorted(p.split("date=")[1][:8]
                  for p in glob.glob(str(FDATA / "fut_daily" / "date=*" / "data.parquet")))
    cfg = load_config(Path("/git/zer0share/config/settings.toml"))
    fetcher = TushareFetcher(cfg.tushare_token, cfg.tushare_http_url)

    report = []
    for t in args.table:
        if args.dry_run:
            tdir = DATA_ROOT / FETCHERS[t][1] / t
            have = [p.name.split("=", 1)[1] for p in tdir.glob("date=*")
                    if (p / "data.parquet").exists()]
            lo = max(args.d0, min(have)) if have else args.d0
            hi = min(args.d1, max(have)) if have else args.d1
            todo = [d for d in days if lo <= d <= hi
                    and rows(tdir / f"date={d}") == 0]
            report.append({"table": t, "dry": True, "todo": len(todo)})
            print(f"[{t}] dry todo {len(todo)}", flush=True)
            continue
        report.append(run_table(t, days, fetcher, args.workers, args.d0, args.d1, args.cap))
        # 每表跑完就落盘, 中断也能续
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps({"errors": ERRS, "results": report},
                                  ensure_ascii=False, indent=1))
    print(json.dumps(report, ensure_ascii=False, indent=1), flush=True)
    print("errors", ERRS, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())