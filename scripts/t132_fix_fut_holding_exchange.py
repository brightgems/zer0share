#!/usr/bin/env python3
"""t132: 修 fut_holding 2026 分区 schema 漂移 —— 200 个分区丢 `exchange` 列。

根因: scripts/t121_backfill_fut_parallel.py 走 ts.pro_api 裸调用 (未传 fields),
主端点默认字段集不含 exchange; 而正常 sync 走 fetcher.fetch_fut_holding(fields=FUT_HOLDING_COLS)
带 exchange。-> 20260105..20261103 这 200 个分区 9 列, 其余 5822 个 10 列。
后果: 任何 `filters=[("exchange","=","...")]` 或按 exchange 分组的读取会静默丢掉 2026 全部行
      (parquet dataset 直接报 no field, 但逐分区读+忽略异常则静默为 0)。

修法: 用其余分区建 symbol -> exchange 映射 (每 symbol 取众数), 给 200 个分区补列。
      映射覆盖不到的 symbol 记入报告, 不回填 NULL 冒充。
幂等: 已有 exchange 列的分区跳过。

用法: python scripts/t132_fix_fut_holding_exchange.py [--dry-run]
输出: /git/quant_factors/results/t132_fut_holding_exchange.json
"""
from __future__ import annotations

import argparse
import collections
import glob
import json
import re
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, "/git/zer0share")

FUT = Path("/quantdata/zer0share/data/futures/fut_holding")
OUT = Path("/git/quant_factors/results/t132_fut_holding_exchange.json")
GOOD_COLS = ["trade_date", "symbol", "broker", "vol", "vol_chg", "long_hld",
             "long_chg", "short_hld", "short_chg", "exchange"]


def build_map(parts: list[str]) -> dict[str, str]:
    m: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for p in parts:
        t = pq.read_table(p, columns=["symbol", "exchange"]).to_pandas()
        for s, e in zip(t["symbol"].astype(str), t["exchange"].astype(str)):
            m[s][e] += 1
    return {k: c.most_common(1)[0][0] for k, c in m.items()}


def prod(s: str) -> str:
    return re.sub(r"\d+$", "", s.upper())


def build_product_map(parts: list[str]) -> dict[str, str]:
    """品种 -> 交易所。合约代码逐日滚动, 2026 新挂牌代码在历史分区里必然查不到,
    必须退化到品种级映射 (实测 1153 个 2026 symbol 用品种级 100% 覆盖)。"""
    m: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for p in parts:
        t = pq.read_table(p, columns=["symbol", "exchange"]).to_pandas()
        for s, e in zip(t["symbol"].astype(str), t["exchange"].astype(str)):
            m[prod(s)][e] += 1
    return {k: c.most_common(1)[0][0] for k, c in m.items()}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    parts = sorted(glob.glob(str(FUT / "date=*" / "data.parquet")))
    bad, good_ = [], []
    for p in parts:
        names = pq.ParquetFile(p).schema_arrow.names
        (good_ if "exchange" in names else bad).append(p)
    print(f"parts {len(parts)} good {len(good_)} missing-exchange {len(bad)}", flush=True)

    smap = build_map(good_)                # 全历史扫 (5822 分区 × 2 列, ~2min)
    pmap = build_product_map(good_)
    print(f"symbol->exchange map {len(smap)} / product map {len(pmap)}", flush=True)

    report: dict = {"parts": len(parts), "bad": len(bad), "map_size": len(smap),
                    "product_map_size": len(pmap),
                    "patched": 0, "rows": 0, "unmapped": {}, "dates": []}
    for p in bad:
        d = p.split("date=")[1].split("/")[0]
        df = pq.read_table(p).to_pandas()
        df["exchange"] = df["symbol"].astype(str).map(smap)
        miss = df["exchange"].isna()
        if miss.any():
            df.loc[miss, "exchange"] = df.loc[miss, "symbol"].astype(str).map(
                lambda s: pmap.get(prod(s)))
        n_null = int(df["exchange"].isna().sum())
        if n_null:
            print(f"  {d} {n_null} rows unmapped, skip write", flush=True)
            report["unmapped"].setdefault("_null_rows", {})[d] = n_null
            continue
        if args.dry_run:
            report["dates"].append(d)
            continue
        df[GOOD_COLS].to_parquet(p, index=False)
        report["patched"] += 1
        report["rows"] += len(df)
        report["dates"].append(d)
        if report["patched"] % 20 == 0:
            print(f"  patched {report['patched']}/{len(bad)} rows={report['rows']}", flush=True)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, ensure_ascii=False, indent=1))
    print(json.dumps({k: v for k, v in report.items() if k != "dates"},
                     ensure_ascii=False, indent=1), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())