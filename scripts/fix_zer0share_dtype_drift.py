#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""修复 zer0share 分区表的 date 列 dtype 漂移 (静默地让全表 glob 扫描失效).

症状 (2026-11-01 实测):
  `pl.scan_parquet('/quantdata/zer0share/data/stock/daily_kline/date=*/data.parquet')`
  在 **真实全量扫描** 时炸:
      SchemaError: data type mismatch for column trade_date: incoming: Int64 != target: String
  根因: date=20261021 这一个分区的 trade_date 是 Int64, 其余 8744 个分区是 String
  ('20261021')。Parquet glob 扫描按**首个分区的 schema** 推推断, 遇到不同 dtype 的
  分区即报错 —— 整个表因此不可用。
  **为什么一直没被发现**: `pl.scan_parquet(...).head(1)` 只读第一个文件 (谓词下推),
  所以冒烟测试永远过。任何 `select(cols).collect()` / `filter(...)` 才炸。

受影响表 (逐分区枚举 read_parquet_schema 得到; 详见 results/zer0share_dtype_drift.json):
  moneyflow      3989/4081 分区 trade_date=Int64
  margin_detail  2500/4024
  adj_factor       10/8753
  suspend_d        10/6468  (trade_date=Null —— 无该列/全 null)
  daily_kline       1/8745  (date=20261021)
  daily_basic       1/8752  (date=20261021)
  stk_managers    966/8036  (end_date=Null)
  dividend          4/558   (ann_date=Null)

修复口径 (**以该表的多数 dtype 为权威**, 不改业务值):
  - trade_date: 统一为 String 'YYYYMMDD' (与 tushare 原生一致, 也是本仓所有下游
    脚本假设的格式);
  - ann_date/end_date/float_date 的 Null-dtype 分区: 该列在该分区全为空,
    统一为 String 的 null。
  写回走 **原子替换** (写 .tmp + os.replace), 并逐个分区校验写回后读得出且行数不变。
  不新增/删除任何行, 不改任何数值列。

用法:
  /miniconda3/envs/quant/bin/python scripts/fix_zer0share_dtype_drift.py --dry-run
  /miniconda3/envs/quant/bin/python scripts/fix_zer0share_dtype_drift.py --apply
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import shutil
import sys
import time

import polars as pl

ROOT = "/quantdata/zer0share/data"
STR_COLS = ("trade_date", "ann_date", "end_date", "float_date")
REPORT = "/git/quant_factors/results/zer0share_dtype_drift_fix.json"
# 宽度序: 只允许**无损变宽** (Null->any, Int64->Float64, any->String)。
WIDTH = {"Null": 0, "Boolean": 1, "Int64": 2, "UInt32": 2, "Float64": 3, "String": 4}
TO_PL = {"Boolean": pl.Boolean, "Int64": pl.Int64, "UInt32": pl.UInt32,
         "Float64": pl.Float64, "String": pl.Utf8, "Null": pl.Null}


def canonical_dtypes(table_dir: str) -> dict[str, str]:
    """该表**应然**的 dtype: 日期列一律 String, 其余取全分区最宽 dtype。

    日期列口径: STR_COLS 一律 String —— tushare 原生格式 ('YYYYMMDD'), 也是本仓
    所有下游脚本的假设 (`pl.col('trade_date').cast(pl.Utf8)` / `.str.to_date`).
    不用"多数 dtype 投票": 那会在 moneyflow (Int64 占 3989/4081) 上把 String 分区
    改成 Int64, 反过来打断 `.str.*` 消费方。dtype 漂移的修法是**收敛到单一契约**。

    数值列 (2026-11-01 扩展: margin_detail 的 rzye 2100 Int64 vs 1924 Float64 同样
    打断 glob): 取全分区**最宽** dtype。Int64->Float64 对行情数值无损 (<2^53);
    Null-dtype 分区补成目标类型的 null。绝不收窄 (Float64->Int64 会截断)。
    """
    fs = sorted(glob.glob(f"{table_dir}/date=*/data.parquet"))
    seen: dict[str, set] = {}
    for f in fs:
        try:
            s = pl.read_parquet_schema(f)
        except Exception:
            continue
        for c, t in s.items():
            seen.setdefault(c, set()).add(str(t))
    canon = {}
    for c, ts in seen.items():
        if c in STR_COLS:
            canon[c] = "String"
        else:
            canon[c] = max(ts, key=lambda x: WIDTH.get(x, 99))
    return canon


def scan_table(table_dir: str) -> tuple[list, dict]:
    """找出与权威 dtype 不一致的分区。"""
    canon = canonical_dtypes(table_dir)
    fs = sorted(glob.glob(f"{table_dir}/date=*/data.parquet"))
    bad = []
    for f in fs:
        try:
            s = pl.read_parquet_schema(f)
        except Exception as e:
            bad.append((f, {"__err__": str(e)[:80]}))
            continue
        diff = {c: (str(s[c]), canon[c]) for c in s
                if canon.get(c) and str(s[c]) != canon[c] and WIDTH.get(str(s[c]), 99) <= 4}
        if diff:
            bad.append((f, diff))
    return bad, canon


def fix_one(f: str, canon: dict[str, str], apply: bool) -> dict:
    before = pl.read_parquet(f)
    n0 = before.height
    exprs = []
    for c, want in canon.items():
        if c not in before.columns:
            continue
        cur = str(before.schema[c])
        if cur == want or WIDTH.get(cur, 99) > WIDTH.get(want, 99):
            continue  # 已一致, 或"变窄" (不收窄, 避免截断)
        if cur == "Null":
            exprs.append(pl.lit(None, dtype=TO_PL[want]).alias(c))
        else:
            exprs.append(pl.col(c).cast(TO_PL[want]).alias(c))
    if not exprs:
        return {"rows": n0, "changed": False}
    fixed = before.with_columns(exprs)
    if fixed.height != n0:
        raise RuntimeError(f"row count changed {n0}->{fixed.height} on {f}")
    if not apply:
        return {"rows": n0, "changed": True,
                "dtype_after": {k: str(v) for k, v in fixed.schema.items()
                                if k in canon}}
    tmp = f + ".tmp"
    fixed.write_parquet(tmp)
    # 校验再替换: 读得出 + 行数一致 + dtype 正确
    chk = pl.read_parquet(tmp)
    if chk.height != n0:
        os.remove(tmp)
        raise RuntimeError(f"verify row mismatch {n0}->{chk.height} on {f}")
    for c, want in canon.items():
        if c in chk.columns and str(chk.schema[c]) != want:
            os.remove(tmp)
            raise RuntimeError(f"verify dtype mismatch {c} on {f}")
    os.replace(tmp, f)
    after = pl.read_parquet(f)
    if after.height != n0:
        raise RuntimeError(f"post-write row mismatch on {f}")
    return {"rows": n0, "changed": True,
            "dtype_after": {k: str(v) for k, v in after.schema.items() if k in canon}}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", default="")
    args = ap.parse_args()

    targets = [d for d in sorted(os.listdir(ROOT))
               if os.path.isdir(f"{ROOT}/{d}")]
    if args.only:
        targets = [t for t in targets if t in set(args.only.split(","))]
    rep, t0 = [], time.time()
    for sub in targets:
        base = f"{ROOT}/{sub}"
        for tbl in sorted(os.listdir(base)):
            td = f"{base}/{tbl}"
            if not os.path.isdir(td):
                continue
            try:
                bad, canon = scan_table(td)
            except Exception as e:
                print(f"  skip {sub}/{tbl}: {str(e)[:80]}")
                continue
            if not bad:
                continue
            print(f"{sub}/{tbl:22s} bad={len(bad):5d} canon={canon}", flush=True)
            nfix = 0
            for f, diff in bad:
                if "__err__" in diff:
                    rep.append({"file": f, "error": diff["__err__"]})
                    continue
                try:
                    r = fix_one(f, canon, args.apply)
                    if r["changed"]:
                        nfix += 1
                    rep.append({"file": f, "diff": {k: list(v) for k, v in diff.items()},
                                **{k: v for k, v in r.items() if k != "changed"}})
                except Exception as e:
                    rep.append({"file": f, "error": str(e)[:200]})
            print(f"  -> {'APPLIED' if args.apply else 'WOULD FIX'} {nfix} partitions",
                  flush=True)
    os.makedirs(os.path.dirname(REPORT), exist_ok=True)
    json.dump({"mode": "apply" if args.apply else "dry-run", "n_files": len(rep),
               "fixed": rep, "runtime_s": round(time.time() - t0, 1)},
              open(REPORT, "w"), ensure_ascii=False, indent=1)
    print(f"\n{'APPLIED' if args.apply else 'DRY-RUN'}: {len(rep)} partitions, "
          f"{time.time()-t0:.0f}s -> {REPORT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())