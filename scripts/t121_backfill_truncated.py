#!/usr/bin/env python3
"""t121/t123 回补: 修复被静默截断/单腿污染的存量分区。

1) fut_holding 2026 全部分区 (200 个) 精确 4000 行 = 单页封顶截断, 上游真值
   8k~11k。用分页直取重写。merge 用修好的业务主键 (trade_date,symbol,broker),
   不会塌缩。
2) margin_detail 2026 有 14 个分区只有 SH 腿 (2368 行 ETF-only 指纹), 缺 SZ/BJ
   个股两融。带 exchange=SZSE 重取 (主端点实测该参数返全量 4486 行)。

只走 DailyPartitionStore, 不碰 meta.duckdb (单写锁)。重跑幂等。
旧分区先拷 .bak.t121 备份。

用法: /miniconda3/envs/quant/bin/python scripts/t121_backfill_truncated.py [--dry-run] [--only fut|margin]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, "/git/zer0share")

import tushare as ts                                     # noqa: E402
from zer0share.config import load_config                  # noqa: E402
from zer0share.storage import DailyPartitionStore         # noqa: E402

DATA = Path("/quantdata/zer0share/data")
OUT = Path("/git/quant_factors/results/t121_backfill_truncated.json")
MAIN = "https://tl.kaixin8.top/tushare/sdk"
PAGE = 4000


def paged(pro, api: str, **kw):
    """按 PAGE 分页取全; 满页即翻。"""
    parts, off = [], 0
    while off < 200000:
        k = dict(kw) if off == 0 else {**kw, "offset": off, "limit": PAGE}
        df = getattr(pro, api)(**k)
        n = 0 if df is None else len(df)
        if n:
            parts.append(df)
        if n < PAGE:
            break
        off += n
        time.sleep(0.05)
    if not parts:
        return None
    import pandas as pd
    return pd.concat(parts, ignore_index=True)


def rows(path: Path) -> int:
    f = path / "data.parquet"
    return pq.ParquetFile(f).metadata.num_rows if f.exists() else 0


def backup(part: Path) -> None:
    f = part / "data.parquet"
    if f.exists():
        shutil.copy2(f, part / "data.parquet.bak.t121")


def do_fut_holding(pro, dry: bool) -> dict:
    tdir = DATA / "futures/fut_holding"
    parts = sorted(tdir.glob("date=2026*"))
    todo = [p for p in parts if rows(p) == PAGE]
    print(f"fut_holding: 2026 分区 {len(parts)}, 精确4000行 {len(todo)}", flush=True)
    if dry:
        return {"table": "fut_holding", "todo": len(todo)}
    store = DailyPartitionStore(tdir)
    ok = fail = 0
    errs: dict[str, int] = {}
    grew = []
    for i, p in enumerate(todo, 1):
        d = p.name.split("=", 1)[1]
        before = rows(p)
        try:
            df = paged(pro, "fut_holding", trade_date=d)
        except Exception as e:  # noqa: BLE001
            k = str(e)[:50]
            errs[k] = errs.get(k, 0) + 1
            fail += 1
            time.sleep(1.5)
            continue
        if df is None or len(df) <= before:
            fail += 1
            time.sleep(0.5)
            continue
        df = df.drop_duplicates(ignore_index=True)
        backup(p)
        store.write(d, df)
        after = rows(p)
        grew.append((d, before, after))
        ok += 1
        if i % 20 == 0:
            print(f"  {i}/{len(todo)} ok={ok} fail={fail} last={d} {before}->{after}", flush=True)
        time.sleep(0.25)
    return {"table": "fut_holding", "todo": len(todo), "ok": ok, "fail": fail,
            "errors": errs, "sample": grew[:3] + grew[-3:] if grew else []}


def do_margin(pro, dry: bool) -> dict:
    tdir = DATA / "stock/margin_detail"
    all_parts = sorted(p for p in tdir.glob("date=2026*")
                       if p.name.split("=", 1)[1].isdigit())
    todo = []
    for p in all_parts:
        f = p / "data.parquet"
        if not f.exists():
            continue
        try:
            col = pq.read_table(f, columns=["ts_code"]).column("ts_code").to_pylist()
        except Exception:
            continue
        legs = {x[-2:] for x in col if isinstance(x, str)}
        if "SZ" not in legs:
            todo.append(p)
    print(f"margin_detail: 2026 分区 {len(all_parts)}, 缺 SZ 腿 {len(todo)}", flush=True)
    if dry:
        return {"table": "margin_detail", "todo": len(todo),
                "dates": [p.name.split("=", 1)[1] for p in todo]}
    store = DailyPartitionStore(tdir)
    ok = fail = 0
    errs: dict[str, int] = {}
    grew = []
    for p in todo:
        d = p.name.split("=", 1)[1]
        before = rows(p)
        df = None
        for attempt in range(3):
            try:
                df = paged(pro, "margin_detail", trade_date=d, exchange="SZSE")
                break
            except Exception as e:  # noqa: BLE001
                k = str(e)[:50]
                errs[k] = errs.get(k, 0) + 1
                time.sleep(5 * (attempt + 1))
        if df is None or len(df) <= before:
            fail += 1
            continue
        df = df.drop_duplicates(ignore_index=True)
        backup(p)
        store.write(d, df)
        grew.append((d, before, rows(p)))
        ok += 1
        time.sleep(0.4)
    return {"table": "margin_detail", "todo": len(todo), "ok": ok, "fail": fail,
            "errors": errs, "result": grew}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", choices=["fut", "margin"])
    args = ap.parse_args()

    cfg = load_config(Path("/git/zer0share/config/settings.toml"))
    pro = ts.pro_api(cfg.tushare_token)
    pro._DataApi__http_url = MAIN

    report = []
    if args.only in (None, "fut"):
        report.append(do_fut_holding(pro, args.dry_run))
    if args.only in (None, "margin"):
        report.append(do_margin(pro, args.dry_run))

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, ensure_ascii=False, indent=1))
    print("\n" + json.dumps(report, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())