#!/usr/bin/env python3
"""t215 回补 margin (融资融券, 交易所级) 全历史。

发现 (2026-11-21 巡检, audit_partition_gaps --calendar stock):
  stock/margin 仅 108 个分区 / 基准 ~4000 交易日 = 缺 97.3%:
    2010:76  2011-2017:0  2018:22  2019-2025:0  2026:10
  根因 (已在 schema.py 记录): 投影里声明上游不返回的 `name` 列, 上游用
  [upstream_pool_exhausted] 兜底报错 → 与真拥塞同码 → 每晚整表失败。
  2026-11-14 去掉 name 后修复, 但**历史从未回补**, 游标只从 11-13 往前推。

上游实测 (2026-11-21 11:28): 20110104 / 20150701 / 20200102 / 20261113 /
20261120 全部正常返回 1-3 行 (SSE/SZSE/BSE 汇总, 非个股明细) → 该表极小,
全史约 1.2 万行, 单日一次请求。

纪律:
  - 只写缺失分区或 0 行分区; 已有数据的绝不覆盖 (--force 才覆盖)。
  - 空响应不落盘 (t119), 记入 empty 报告。
  - 走 DailyPartitionStore.write (原子写)。
  - 不碰 meta.duckdb, 不与 16:00 sync 争。
  - 幂等: 中断后重跑自动跳过已完成日子。
  - --until-time 到点优雅退出, 剩余留待次日 (上游拥塞窗口以分钟计, 硬撑无益)。

用法:
  python scripts/t215_backfill_margin.py                      # 全史补齐
  python scripts/t215_backfill_margin.py --from 20100101 --to 20120101
  python scripts/t215_backfill_margin.py --until-time 15:30   # 16:00 sync 前收工
  python scripts/t215_backfill_margin.py --dry-run
"""
from typing import Any

import argparse
import glob
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, "/git/zer0share")

from zer0share.config import load_config                      # noqa: E402
from zer0share.fetcher import TushareFetcher                  # noqa: E402
from zer0share.storage import DailyPartitionStore             # noqa: E402

DATA = Path("/quantdata/zer0share/data")
TDIR = DATA / "stock" / "margin"
CAL_SRC = DATA / "stock" / "daily_kline"        # 交易日历基准
OUT = Path("/git/quant_factors/results/t215_backfill_margin.json")

D0_DEFAULT = "20100331"     # 两融业务起点
# 拥塞策略 (2026-11-21 实测): 主端点 margin 单日请求命中 upstream_pool_exhausted
# 的频率很高 (2010 段实测 4/12 日), 且**按日不按轮** —— 死等 30/120/300 阶梯会把
# 单日成本抬到 30s+ (3934 日 = 32h)。改为「单发一次过 → 记入 deferred → 全表过完
# 再回扫 N 轮」: 拥塞日聚在一起时一轮回扫就能带走, 未拥塞日毫秒级通过。
# 连续 3 次拥塞视为池整体不可用, 全表暂停 60s 再继续 (拥塞窗口以分钟计)。
POOL_STREAK_PAUSE = 30
POOL_HIT_SLEEP = 4          # 单次拥塞: 小退即走, 不阻塞全表
POOL_PASSES = 3
PASS_SLEEP = 45
SLEEP = 1.2                 # 频率闸: 0.2s 连发会被池判拥塞 (2026-11-21 实测
                            # 连发 199 日全撞墙, 而间隔 1s 的手工探针 3/3 成功)
SAVE_EVERY = 100


def rows_of(p: Path) -> int:
    f = p / "data.parquet"
    try:
        return pq.ParquetFile(f).metadata.num_rows if f.exists() else 0
    except Exception:
        return 0


def calendar(d0: str, d1: str) -> list[str]:
    days = sorted(p.split("date=")[1][:8]
                  for p in glob.glob(str(CAL_SRC / "date=*" / "data.parquet")))
    return [d for d in days if d0 <= d <= d1]


def existing() -> dict[str, int]:
    return {Path(d).name.split("=", 1)[1]: rows_of(Path(d))
            for d in sorted(glob.glob(str(TDIR / "date=*")))}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="d0", default=D0_DEFAULT)
    ap.add_argument("--to", dest="d1", default=None)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="覆盖已有非空分区")
    ap.add_argument("--until-time", default=None, help="HH:MM 到点优雅退出")
    ap.add_argument("--max-requests", type=int, default=0)
    ap.add_argument("--recent-first", action="store_true",
                    help="从最新日期往回扫: 近年数据是两融因子研究的主战场, "
                         "远年历史拥塞更严重, 放后面")
    args = ap.parse_args()

    cal = calendar(args.d0, args.d1 or "20991231")
    have = existing()
    todo = [d for d in cal
            if args.force or have.get(d, 0) <= 0]
    if args.recent_first:
        todo = sorted(todo, reverse=True)
    print(f"日历 {cal[0]}..{cal[-1]} 共 {len(cal)} 交易日; "
          f"已有 {len(cal) - len(todo)}; 待补 {len(todo)}", flush=True)
    if args.dry_run or not todo:
        return 0

    deadline = None
    if args.until_time:
        hh, mm = args.until_time.split(":")
        now = datetime.now()
        deadline = now.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)

    cfg = load_config()
    fetcher = TushareFetcher(cfg.tushare_token, cfg.tushare_http_url)
    store = DailyPartitionStore(TDIR, date_cols=["trade_date"])

    report = {"started": datetime.now().isoformat(timespec="seconds"),
              "from": cal[0], "to": cal[-1], "todo": len(todo),
              "written": {}, "empty": [], "failed": {}, "pool_deferred": []}
    n_ok = n_empty = n_fail = 0
    t0 = time.time()
    deferred: list[str] = []
    pool_streak = 0

    def try_one(d: str) -> tuple[str, Any]:
        """单发一次: -> ('ok', df) / ('empty', df) / ('pool', None) / ('fail', err)"""
        try:
            df = fetcher.fetch_margin(d)
        except Exception as e:
            msg = str(e)
            return ("pool", None) if "pool_exhausted" in msg else ("fail", msg[:160])
        return ("ok", df) if len(df) else ("empty", df)

    def expired() -> bool:
        return deadline is not None and datetime.now() >= deadline

    def sweeper(dates: list[str], tag: str) -> list[str]:
        """过一遍给定日子, 返回仍需 deferred 的。"""
        nonlocal n_ok, n_empty, n_fail, pool_streak
        still: list[str] = []
        for i, d in enumerate(dates, 1):
            if expired():
                still.extend(dates[i - 1:])
                print(f"⏰ 到点 {args.until_time} 退出, 剩 {len(still)} 日", flush=True)
                break
            kind, payload = try_one(d)
            if kind == "ok":
                if not args.dry_run:
                    store.write(d, payload)
                report["written"][d] = len(payload)
                n_ok += 1
                pool_streak = 0
            elif kind == "empty":
                report["empty"].append(d)
                n_empty += 1
                pool_streak = 0
            elif kind == "pool":
                still.append(d)
                pool_streak += 1
                if pool_streak >= 3:
                    print(f"  ⏸ 连续 {pool_streak} 次拥塞, 暂停 {POOL_STREAK_PAUSE}s "
                          f"({d})", flush=True)
                    time.sleep(POOL_STREAK_PAUSE)
                    pool_streak = 0
                else:
                    time.sleep(POOL_HIT_SLEEP)
                continue
            else:
                report["failed"][d] = payload
                n_fail += 1
                pool_streak = 0
            if n_ok % SAVE_EVERY == 0 and n_ok:
                report["written_n"] = n_ok
                report["elapsed_s"] = round(time.time() - t0, 1)
                OUT.parent.mkdir(parents=True, exist_ok=True)
                OUT.write_text(json.dumps(report, ensure_ascii=False, indent=1))
            time.sleep(SLEEP)
        print(f"{tag}: 本轮写 {n_ok} 累计 / 待回扫 {len(still)} "
              f"({time.time() - t0:.0f}s)", flush=True)
        return still

    deferred = sweeper(todo, "主扫")
    for p in range(1, POOL_PASSES + 1):
        if not deferred or expired():
            break
        print(f"回扫 {p}/{POOL_PASSES}: 剩 {len(deferred)} 日, 等 {PASS_SLEEP}s", flush=True)
        time.sleep(PASS_SLEEP)
        deferred = sweeper(deferred, f"回扫{p}")
    report["pool_deferred"] = deferred
    for d in deferred:
        report["failed"][d] = "pool_exhausted x%d" % (POOL_PASSES + 1)

    report["written_n"] = n_ok
    report["empty_n"] = n_empty
    report["failed_n"] = n_fail
    report["elapsed_s"] = round(time.time() - t0, 1)
    report["finished"] = datetime.now().isoformat(timespec="seconds")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, ensure_ascii=False, indent=1))
    print(f"完成: 写 {n_ok} / 空 {n_empty} / 失败 {n_fail} | "
          f"{report['elapsed_s']}s | 报告 {OUT}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())