#!/usr/bin/env python3
"""t137 回补 stk_holdertrade 全历史 (股东增减持, 按公告日分区)。

发现 (2026-11-08 巡检):
  磁盘仅 214 分区, 全部落在 20060101..20060802, 其中 20060101..20060730 为 0 行。
  该表在 cli.STOCK_TABLES 里, 但 sync_runner._missing_history_tables 判据
  (parts=214 < MIN_PARTITIONS_FOR_BUILT=2000 且磁盘 max 早于今天 1 年)
  把它当作"未建成表"每轮 skip -> 常规 sync 永远补不上 (与 t127 fut_holding 同形态)。

上游实测可用 (非 pool_exhausted):
  fetch_stk_holdertrade('20261105') = 71 行 / ('20250115') = 39 / ('20200115') = 196
  区间查询 + limit/offset 分页可用 (2020-01 两页 3000+899 行, offset=6000 返回 0)

纪律:
  - 只写缺失分区或 0 行分区; 已有数据的绝不覆盖。
  - **空响应不落盘** (t119): 月区间返回 0 行只记报告。
  - 走 DailyPartitionStore.write (原子写), 按 ann_date 拆分到 date=YYYYMMDD。
  - 不碰 meta.duckdb, 不与 16:00 sync 争。
  - 每 6 个月 flush 进度 JSON。

用法:
  python scripts/t137_backfill_holdertrade.py [--from 20060101] [--to 20261106]
      [--dry-run] [--months-per-call 1] [--verify]
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, "/git/zer0share")

import tushare as ts                                      # noqa: E402
from zer0share.config import load_config                   # noqa: E402
from zer0share.schema import STK_HOLDERTRADE_COLS           # noqa: E402
from zer0share.storage import DailyPartitionStore          # noqa: E402

TDIR = Path("/quantdata/zer0share/data/stock/stk_holdertrade")
OUT = Path("/git/quant_factors/results/t137_backfill_holdertrade.json")
PAGE = 3000
SLEEP = 0.25


def rows(p: Path) -> int:
    f = p / "data.parquet"
    try:
        return pq.ParquetFile(f).metadata.num_rows if f.exists() else 0
    except Exception:
        return 0


def existing_days() -> dict[str, int]:
    out = {}
    for d in sorted(glob.glob(str(TDIR / "date=*"))):
        day = Path(d).name.split("=", 1)[1]
        out[day] = rows(Path(d))
    return out


def month_ranges(d0: str, d1: str) -> list[tuple[str, str]]:
    s = pd.Timestamp(d0)
    e = pd.Timestamp(d1)
    out = []
    cur = s.replace(day=1)
    while cur <= e:
        nxt = (cur + pd.offsets.MonthBegin(1)) - pd.Timedelta(days=1)
        a = max(cur, s).strftime("%Y%m%d")
        b = min(nxt, e).strftime("%Y%m%d")
        out.append((a, b))
        cur = cur + pd.offsets.MonthBegin(1)
    return out


def fetch_range(pro, a: str, b: str) -> tuple[pd.DataFrame, int]:
    """区间分页拉全; 返回 (df, n_calls)。"""
    parts = []
    off = 0
    calls = 0
    while off < 200000:
        df = pro.stk_holdertrade(
            start_date=a, end_date=b,
            fields=",".join(STK_HOLDERTRADE_COLS),
            limit=PAGE, offset=off,
        )
        calls += 1
        n = 0 if df is None else len(df)
        if n:
            parts.append(df)
        if n < PAGE:
            break
        off += PAGE
        time.sleep(SLEEP)
    if not parts:
        return pd.DataFrame(columns=STK_HOLDERTRADE_COLS), calls
    out = pd.concat(parts, ignore_index=True)
    out = out[[c for c in STK_HOLDERTRADE_COLS if c in out.columns]]
    return out.drop_duplicates(ignore_index=True), calls


def main() -> int:
    global OUT
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="d0", default="20060101")
    ap.add_argument("--to", dest="d1", default="20261106")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--verify", action="store_true",
                    help="抽样验证: 区间汇总 vs 单日 ann_date 直取行数")
    ap.add_argument("--err-only", metavar="PREV_JSON", default=None,
                    help="只重试上一轮报告 err 里失败过的月份区间")
    args = ap.parse_args()

    cfg = load_config()
    pro = ts.pro_api(cfg.tushare_token)
    if cfg.tushare_http_url:
        pro._DataApi__http_url = cfg.tushare_http_url

    ex = existing_days()
    todo_months = month_ranges(args.d0, args.d1)
    if args.err_only:
        prev = json.loads(Path(args.err_only).read_text())
        todo_months = [tuple(x["range"]) for x in prev.get("err", [])]
        OUT = Path(str(OUT).replace(".json", "_retry.json"))
        print(f"retry-only mode: {len(todo_months)} failed months from {args.err_only}", flush=True)
    print(f"existing partitions: {len(ex)} (filled={sum(1 for v in ex.values() if v)}), "
          f"months to scan: {len(todo_months)}", flush=True)

    rep: dict = {
        "table": "stk_holdertrade",
        "from": args.d0, "to": args.d1,
        "partitions_before": len(ex),
        "rows_before": sum(ex.values()),
        "months": len(todo_months),
        "written": [], "empty": [], "err": [], "calls": 0,
        "started": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    t0 = time.time()
    written_rows = 0
    store = DailyPartitionStore(TDIR)
    done_months = 0

    for a, b in todo_months:
        try:
            df, calls = fetch_range(pro, a, b)
            rep["calls"] += calls
        except Exception as e:  # noqa: BLE001
            rep["err"].append({"range": [a, b], "err": str(e)[:120]})
            print(f"  {a}~{b} ERR {str(e)[:80]}", flush=True)
            time.sleep(3)
            continue
        if df.empty:
            rep["empty"].append([a, b])
            done_months += 1
            continue
        df["ann_date"] = df["ann_date"].astype(str).str.replace("-", "", regex=False)
        for day, g in df.groupby("ann_date", observed=True):
            day = str(day)
            if len(day) != 8:
                continue
            before = ex.get(day, 0)
            if before > 0:
                continue
            if args.dry_run:
                rep["written"].append({"date": day, "dry": True, "n": int(len(g))})
                continue
            store.write(day, g.reset_index(drop=True))
            after = rows(TDIR / f"date={day}")
            written_rows += after
            rep["written"].append({"date": day, "n": int(after), "src": int(len(g))})
        done_months += 1
        if done_months % 6 == 0:
            rep["elapsed_s"] = round(time.time() - t0, 1)
            OUT.parent.mkdir(parents=True, exist_ok=True)
            OUT.write_text(json.dumps(rep, ensure_ascii=False, indent=1))
            print(f"  [{done_months}/{len(todo_months)}] {a}~{b} "
                  f"parts_written={len(rep['written'])} rows={written_rows:,} "
                  f"calls={rep['calls']} ({time.time()-t0:.0f}s)", flush=True)

    # 抽样验证: 取写过的最早/最新/中间各一天, 用 ann_date 直取对比
    if args.verify and rep["written"] and not args.dry_run:
        chk = []
        w = [x for x in rep["written"] if x.get("n")]
        if w:
            for x in [w[0], w[len(w) // 2], w[-1]]:
                d = x["date"]
                try:
                    direct, _ = fetch_range(pro, d, d)
                    chk.append({"date": d, "partition_rows": x["n"],
                                "range_fetch_rows": int(len(direct))})
                except Exception as e:  # noqa: BLE001
                    chk.append({"date": d, "err": str(e)[:80]})
        rep["verify"] = chk
        print(f"  verify: {chk}", flush=True)

    ex_after = existing_days()
    rep.update(
        partitions_after=len(ex_after),
        rows_after=sum(ex_after.values()),
        elapsed_s=round(time.time() - t0, 1),
        finished=time.strftime("%Y-%m-%d %H:%M:%S"),
    )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(rep, ensure_ascii=False, indent=1))
    print(json.dumps({k: rep[k] for k in
                      ("partitions_before", "partitions_after", "rows_before",
                       "rows_after", "calls", "elapsed_s")}, ensure_ascii=False))
    print(f"  written partitions={len(rep['written'])} empty ranges={len(rep['empty'])} "
          f"err={len(rep['err'])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())