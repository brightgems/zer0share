#!/usr/bin/env python3
"""t127 期货持仓历史空洞回补: fut_holding 2005-2025 全部缺失日 (6751 个交易日)。

发现 (2026-11-07): fut_holding 磁盘仅 896 分区 = 2002(236)+2003(241)+2004(219)+2026(200)。
fut_daily 有 7647 个交易日。缺口 6751 天, 覆盖 2005-2025 整整 21 年。
上游实测可取: 20050601=594 行, 20100601=2585, 20150601=4036, 20200601=6863, 20250102=8336。
(sync_meta 游标停在 2004-03-31; _missing_history_tables 因 parts<2000 且游标陈旧每轮 skip 该表 ->
 靠常规 sync 永远补不上, 只能显式回补。)

纪律:
  - 只写 date= 不存在或 0 行的分区; 已有数据的绝不覆盖 (t121 回补过的 2026 不碰)。
  - **空响应不落盘** (t119 教训: 空响应写成权威空分区会永久固化)。空响应只记入报告。
  - 走 DailyPartitionStore.write (业务主键 trade_date,symbol,broker, 不塌缩)。
  - 不碰 meta.duckdb (单写锁), 不与 16:00 sync 争。
  - 每 50 天 flush 一次进度 JSON。

用法: python scripts/t127_backfill_fut_holding_gap.py [--workers 8] [--from 20050101] [--to 20251231] [--dry-run]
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
TDIR = FDATA / "fut_holding"
OUT = Path("/git/quant_factors/results/t127_backfill_fut_holding.json")
LOCK = threading.Lock()
DONE: list[dict] = []
ERRS: dict[str, int] = {}


def rows(p: Path) -> int:
    f = p / "data.parquet"
    return pq.ParquetFile(f).metadata.num_rows if f.exists() else 0


def work(d: str, fetcher, dry: bool) -> dict:
    p = TDIR / f"date={d}"
    before = rows(p) if p.exists() else 0
    if before > 0:
        return {"date": d, "skip": True, "before": before}
    if dry:
        return {"date": d, "dry": True}
    df = None
    for a in range(4):
        try:
            df = fetcher.fetch_fut_holding(d)
            break
        except Exception as e:  # noqa: BLE001
            k = str(e)[:45]
            with LOCK:
                ERRS[k] = ERRS.get(k, 0) + 1
            time.sleep(min(30, 3 * (2 ** a)))
    if df is None:
        return {"date": d, "err": True}
    if len(df) == 0:
        # t119: 空响应绝不落盘
        return {"date": d, "empty": True}
    DailyPartitionStore(TDIR).write(d, df)
    return {"date": d, "rows": int(len(df)), "after": rows(TDIR / f"date={d}")}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--from", dest="d0", default="20050101")
    ap.add_argument("--to", dest="d1", default="20251231")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    days = sorted(p.split("date=")[1][:8]
                  for p in glob.glob(str(FDATA / "fut_daily" / "date=*" / "data.parquet")))
    todo = [d for d in days if args.d0 <= d <= args.d1
            and rows(TDIR / f"date={d}") == 0]
    print(f"fut_daily {len(days)} 日 [{args.d0},{args.d1}] 待补 {len(todo)}", flush=True)
    if args.dry_run or not todo:
        return 0

    cfg = load_config(Path("/git/zer0share/config/settings.toml"))
    fetcher = TushareFetcher(cfg.tushare_token, cfg.tushare_http_url)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    ok = empty = err = 0
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(work, d, fetcher, False): d for d in todo}
        for i, fu in enumerate(as_completed(futs), 1):
            r = fu.result()
            with LOCK:
                DONE.append(r)
                if r.get("err"):
                    err += 1
                elif r.get("empty"):
                    empty += 1
                else:
                    ok += 1
            if i % 50 == 0 or i == len(todo):
                OUT.write_text(json.dumps(
                    {"todo": len(todo), "done": len(DONE), "ok": ok, "empty": empty,
                     "err": err, "errors": ERRS, "elapsed_s": int(time.time() - t0),
                     "items_sample": DONE[:5] + DONE[-5:]}, ensure_ascii=False, indent=1))
                print(f"  {i}/{len(todo)} ok={ok} empty={empty} err={err} "
                      f"{int(time.time()-t0)}s", flush=True)
    OUT.write_text(json.dumps(
        {"todo": len(todo), "done": len(DONE), "ok": ok, "empty": empty, "err": err,
         "errors": ERRS, "elapsed_s": int(time.time() - t0), "items": DONE},
        ensure_ascii=False, indent=1))
    print(f"DONE ok={ok} empty={empty} err={err} {int(time.time()-t0)}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())