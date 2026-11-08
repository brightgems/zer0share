#!/usr/bin/env python3
"""t138 回补 sw_daily (申万行业日线) 2020-01-09 ~ 今天 全空洞。

发现 (2026-11-08 巡检, 游标 vs 磁盘交叉审计):
  sw_daily 目录 /quantdata/zer0share/data/stock/industry/sw_daily
  磁盘 3117 分区 = 20000104..20200108; meta 游标 = 2018-12-28。
  即 **2020-01-09 起 2496 天 (约 1650 个交易日) 全部缺失** —— 申万行业日线在近 7 年
  是空的。常规 sync 每轮由 SwDailySyncJob 从游标续, 但 MAX_CONSECUTIVE_FAILURES=30
  在 upstream_pool_exhausted/SSL timeout 时提前中止 (见 logs/pipeline.log 38041-38045),
  且 advance_frontier 只跨过真落盘日 -> 卡在 20200108 不动。

上游实测 (2026-11-08):
  sw_daily(trade_date=20200109, fields=SW_DAILY_COLS) = 587 行
  2021/2022/2023/2024/2026 抽样全部 439~587 行; 20250602 = 0 (端午休市, 非交易日)
  区间查询 start=end=1 天 = 与 trade_date 等价; ts_code=None 亦可
  ts_code + 长区间 = [date_range_too_large] -> 必须逐日拉

纪律:
  - 基准日历 = daily_kline 分区 (真实交易日), 只补缺失分区。
  - **空响应不落盘** (t119); 0 行只记 empty, 不写分区。
  - 走 DailyPartitionStore.write (原子写)。不碰 meta.duckdb。
  - 每 10 天 flush 进度 JSON; 指数退避重试 4 次。

用法: python scripts/t138_backfill_sw_daily.py [--from 20200109] [--to 20261106]
        [--sleep 0.35] [--dry-run]
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
import time
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, "/git/zer0share")

import tushare as ts                                     # noqa: E402
from zer0share.config import load_config                  # noqa: E402
from zer0share.schema import SW_DAILY_COLS                 # noqa: E402
from zer0share.storage import DailyPartitionStore          # noqa: E402

TDIR = Path("/quantdata/zer0share/data/stock/industry/sw_daily")
CAL = Path("/quantdata/zer0share/data/stock/daily_kline")
OUT = Path("/git/quant_factors/results/t138_backfill_sw_daily.json")
FIELDS = ",".join(SW_DAILY_COLS)


def rows(p: Path) -> int:
    f = p / "data.parquet"
    try:
        return pq.ParquetFile(f).metadata.num_rows if f.exists() else 0
    except Exception:
        return 0


def trading_days(d0: str, d1: str) -> list[str]:
    out = []
    for p in glob.glob(str(CAL / "date=*")):
        d = Path(p).name.split("=", 1)[1]
        if d0 <= d <= d1:
            out.append(d)
    return sorted(out)


def fetch_day(pro, d: str, tries: int = 4):
    last = ""
    for a in range(tries):
        try:
            df = pro.sw_daily(trade_date=d, fields=FIELDS)
            return df if df is not None else None, ""
        except Exception as e:  # noqa: BLE001
            last = str(e)[:80]
            time.sleep(min(30, 3 * (2 ** a)))
    return None, last


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="d0", default="20000104")
    ap.add_argument("--to", dest="d1", default="20261106")
    ap.add_argument("--sleep", type=float, default=0.35)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    cfg = load_config()
    pro = ts.pro_api(cfg.tushare_token)
    if cfg.tushare_http_url:
        pro._DataApi__http_url = cfg.tushare_http_url

    days = trading_days(args.d0, args.d1)
    todo = [d for d in days if rows(TDIR / f"date={d}") == 0]
    have = len(days) - len(todo)
    print(f"trading days {args.d0}..{args.d1}: {len(days)}, existing {have}, "
          f"to backfill {len(todo)}", flush=True)

    rep = {"table": "sw_daily", "range": [args.d0, args.d1], "days": len(days),
           "existing": have, "todo": len(todo), "ok": 0, "empty": 0, "err": 0,
           "errors": {}, "empty_days": [], "first": None, "last": None,
           "started": time.strftime("%Y-%m-%d %H:%M:%S")}
    if args.dry_run:
        rep["dry_run"] = True
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps(rep, ensure_ascii=False, indent=1))
        return 0

    store = DailyPartitionStore(TDIR)
    t0 = time.time()
    for i, d in enumerate(todo, 1):
        df, err = fetch_day(pro, d)
        if df is None:
            rep["err"] += 1
            k = (err or "unknown")[:45]
            rep["errors"][k] = rep["errors"].get(k, 0) + 1
        elif len(df) == 0:
            rep["empty"] += 1
            rep["empty_days"].append(d)
        else:
            store.write(d, df.reset_index(drop=True))
            rep["ok"] += 1
            rep["first"] = rep["first"] or d
            rep["last"] = d
        if i % 10 == 0:
            rep["elapsed_s"] = round(time.time() - t0, 1)
            OUT.parent.mkdir(parents=True, exist_ok=True)
            OUT.write_text(json.dumps(rep, ensure_ascii=False, indent=1))
            print(f"  {i}/{len(todo)} ok={rep['ok']} empty={rep['empty']} "
                  f"err={rep['err']} last={d} ({time.time()-t0:.0f}s)", flush=True)
        time.sleep(args.sleep)

    rep["elapsed_s"] = round(time.time() - t0, 1)
    rep["partitions_after"] = len(list(TDIR.glob("date=*")))
    rep["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(rep, ensure_ascii=False, indent=1))
    print(json.dumps({k: rep[k] for k in
                      ("ok", "empty", "err", "partitions_after", "elapsed_s")},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())