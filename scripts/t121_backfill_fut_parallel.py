#!/usr/bin/env python3
"""t121 期货持仓并发回补: fut_holding 2026 全部 4000 行残页分区 -> 分页直取重写。

串行版实测 ~100s/分区 (200 分区 >5h), 改并发 8 worker。每次请求失败指数退避。
判据: 分区行数 == 4000 (= 主端点单页封顶指纹) 才回补; 其余跳过。
merge 走修好的 DailyPartitionStore.write (业务主键 trade_date,symbol,broker), 幂等。

用法: python scripts/t121_backfill_fut_parallel.py [--workers 8] [--dry-run]
输出: /git/quant_factors/results/t121_backfill_fut.json (每完成一条 flush)
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, "/git/zer0share")

import tushare as ts                                     # noqa: E402
from zer0share.config import load_config                  # noqa: E402
from zer0share.schema import FUT_HOLDING_COLS              # noqa: E402
from zer0share.storage import DailyPartitionStore         # noqa: E402

DATA = Path("/quantdata/zer0share/data")
TDIR = DATA / "futures/fut_holding"
OUT = Path("/git/quant_factors/results/t121_backfill_fut.json")
MAIN = "https://tl.kaixin8.top/tushare/sdk"
PAGE = 4000
LOCK = threading.Lock()
DONE: list[dict] = []
ERRS: dict[str, int] = {}


def rows(part: Path) -> int:
    f = part / "data.parquet"
    return pq.ParquetFile(f).metadata.num_rows if f.exists() else 0


def paged(pro, api: str, retries: int = 5, **kw):
    parts, off = [], 0
    while off < 200000:
        k = dict(kw) if off == 0 else {**kw, "offset": off, "limit": PAGE}
        df = None
        for a in range(retries):
            try:
                df = getattr(pro, api)(**k)
                break
            except Exception as e:  # noqa: BLE001
                key = str(e)[:40]
                with LOCK:
                    ERRS[key] = ERRS.get(key, 0) + 1
                if "频率" in str(e) or "limit" in str(e).lower():
                    time.sleep(min(40, 5 * (2 ** a)))
                else:
                    time.sleep(min(20, 2 * (2 ** a)))
        if df is None:
            return None
        n = len(df)
        if n:
            parts.append(df)
        if n < PAGE:
            break
        off += n
    return pd.concat(parts, ignore_index=True) if parts else None


def work(p: Path, pro, dry: bool) -> dict:
    d = p.name.split("=", 1)[1]
    before = rows(p)
    if before != PAGE:
        return {"date": d, "before": before, "after": before, "skip": True}
    if dry:
        return {"date": d, "before": before, "dry": True}
    df = paged(pro, "fut_holding", trade_date=d,
               fields=",".join(FUT_HOLDING_COLS))
    if df is None or len(df) <= before:
        return {"date": d, "before": before, "after": before, "fail": True}
    df = df.drop_duplicates(ignore_index=True)
    f = p / "data.parquet"
    shutil.copy2(f, p / "data.parquet.bak.t121")
    store = DailyPartitionStore(TDIR)
    store.write(d, df)
    after = rows(p)
    return {"date": d, "before": before, "after": after}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    cfg = load_config(Path("/git/zer0share/config/settings.toml"))
    pro = ts.pro_api(cfg.tushare_token)
    pro._DataApi__http_url = MAIN

    todo = sorted(p for p in TDIR.glob("date=2026*") if rows(p) == PAGE)
    print(f"todo {len(todo)} (2026 分区 {len(list(TDIR.glob('date=2026*')))})", flush=True)
    if args.dry_run or not todo:
        return 0

    OUT.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    ok = fail = 0
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(work, p, pro, False): p for p in todo}
        for i, fu in enumerate(as_completed(futs), 1):
            r = fu.result()
            with LOCK:
                DONE.append(r)
                if r.get("fail"):
                    fail += 1
                else:
                    ok += 1
            if i % 10 == 0 or i == len(todo):
                OUT.write_text(json.dumps({"todo": len(todo), "done": len(DONE),
                                           "ok": ok, "fail": fail,
                                           "errors": ERRS, "elapsed_s": int(time.time() - t0),
                                           "items": DONE}, ensure_ascii=False, indent=1))
                print(f"  {i}/{len(todo)} ok={ok} fail={fail} {int(time.time()-t0)}s", flush=True)
    OUT.write_text(json.dumps({"todo": len(todo), "done": len(DONE), "ok": ok, "fail": fail,
                               "errors": ERRS, "elapsed_s": int(time.time() - t0),
                               "items": DONE}, ensure_ascii=False, indent=1))
    print("DONE ok=%d fail=%d %ds" % (ok, fail, int(time.time() - t0)), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())