#!/usr/bin/env python3
"""全库分区空洞审计 (t127/t128 的发现工具)。

背景: t115/t119/t121 都是"某日分区残页/空分区", 而 t127 是另一种形态 ——
表整体只覆盖某几年, 中间的交易日**根本没有分区**。前三种都被 t115/t119 的守卫抓到,
这一种没有任何守卫: store.exists(date) 只判存在, 从不问"该存在的日子少了多少"。

本脚本以 fut_daily / trade_cal 的交易日历为基准 (A 股 + 期货都适用, 用 --calendar),
逐表算: 基准日数 / 有分区数 / 缺日数 / 缺日率 / 最近分区 / 首分区 / 缺失年份分布。
只读目录列表 + parquet metadata (不读数据), 全库秒级。

用法:
  python scripts/audit_partition_gaps.py                       # 默认 fut_daily 日历
  python scripts/audit_partition_gaps.py --calendar stock     # 用 stock/daily_kline
  python scripts/audit_partition_gaps.py --min-gap-ratio 0.05
输出: JSON 到 stdout; --out 写文件。
"""
from __future__ import annotations

import argparse
import glob
import json
from pathlib import Path

DATA = Path("/quantdata/zer0share/data")


def calendar_days(kind: str) -> list[str]:
    base = {"futures": DATA / "futures/fut_daily", "stock": DATA / "stock/daily_kline"}[kind]
    return sorted(p.split("date=")[1][:8]
                  for p in glob.glob(str(base / "date=*" / "data.parquet")))


def table_days(tdir: Path) -> list[str]:
    return sorted(p.split("date=")[1][:8]
                  for p in glob.glob(str(tdir / "date=*" / "data.parquet")))


def audit(cal: list[str], min_ratio: float) -> dict:
    """遍历 DATA 下所有 date=* 分区表。"""
    rows = []
    for sub in sorted(DATA.glob("*/")):
        for tdir in sorted(sub.glob("*/")):
            if not tdir.is_dir() or not any(tdir.glob("date=*/data.parquet")):
                continue
            have = table_days(tdir)
            if not have:
                continue
            hs = set(have)
            # 只在该表自己的覆盖区间内判缺 (避免把"上线前"算成缺失)
            lo, hi = have[0], have[-1]
            inrange = [d for d in cal if lo <= d <= hi]
            miss = [d for d in inrange if d not in hs]
            ratio = len(miss) / len(inrange) if inrange else 0.0
            yrs: dict[str, int] = {}
            for d in miss:
                yrs[d[:4]] = yrs.get(d[:4], 0) + 1
            rows.append({
                "table": f"{sub.name}/{tdir.name}",
                "parts": len(have), "first": lo, "last": hi,
                "cal_days_in_range": len(inrange), "missing": len(miss),
                "gap_ratio": round(ratio, 4),
                "missing_by_year": dict(sorted(yrs.items())),
            })
    rows.sort(key=lambda r: -r["gap_ratio"])
    flagged = [r for r in rows if r["gap_ratio"] >= min_ratio]
    return {"flagged": flagged, "all": rows,
            "summary": {"tables": len(rows), "flagged": len(flagged),
                        "min_gap_ratio": min_ratio}}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--calendar", choices=["futures", "stock"], default="futures")
    ap.add_argument("--min-gap-ratio", type=float, default=0.02)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    cal = calendar_days(args.calendar)
    rep = audit(cal, args.min_gap_ratio)
    rep["summary"]["calendar"] = args.calendar
    rep["summary"]["calendar_days"] = len(cal)
    rep["summary"]["calendar_range"] = [cal[0], cal[-1]] if cal else None

    print(json.dumps(rep["summary"], ensure_ascii=False, indent=1))
    print(f"{'table':40s} {'parts':>6s} {'miss':>6s} {'ratio':>7s}  years")
    for r in rep["flagged"]:
        ys = ",".join(f"{y}:{n}" for y, n in r["missing_by_year"].items())
        print(f"{r['table']:40s} {r['parts']:6d} {r['missing']:6d} {r['gap_ratio']:7.3f}  {ys[:70]}")
    if args.out:
        Path(args.out).write_text(json.dumps(rep, ensure_ascii=False, indent=1))
        print("saved", args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())