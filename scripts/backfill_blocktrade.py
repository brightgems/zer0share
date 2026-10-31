"""backfill block_trade 缺失交易日 (2024-01 ~ 今日).

背景: 本地 block_trade 分区在 2024 后大幅缺失 (683 个交易日只有 253 天有数据,
其中大部分缺失日是**当日有大宗成交而分区根本不存在** —— 探针实测 fetch_block_trade
对这些日子返回 79~127 行)。若不先补数据, 任何大宗交易研究都会把"数据缺口"
读成"事件消失"。

只补缺失日: 已有 date=* 分区的日子一律跳过 (fetch 返回 0 行的日子下次还会重试,
但幂等 —— 写入走 backfill_all.merge_partition, 按 (ts_code, trade_date) 去重)。
token 从 config/settings.toml 读, 不硬编码。

用法: /miniconda3/envs/quant/bin/python scripts/backfill_blocktrade.py [--dry-run]
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import sys
import time
import duckdb
import pandas as pd
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_all as BA  # noqa: E402
from backfill_all import TOKEN, MAIN_URL, log, merge_partition, update_meta  # noqa: E402

# upstream backfill_all.PART/SPEC 里没有 block_trade。不改上游文件 (它被每日 cron 与
# 其它回补流程共用), 只在本进程注册 —— 可逆、零污染。
#   - block_trade 同一天同一只股票**可能有多行** (不同营业部/不同成交笔), 按
#     (ts_code, trade_date) 去重会静默删掉真实记录 -> 必须走 REPLACE_WHOLE_DAY
#     (整日覆写)。本脚本本来就是逐日整取, 语义一致。
BA.PART["block_trade"] = ("stock", "block_trade")
BA.REPLACE_WHOLE_DAY.add("block_trade")

import tushare as ts

PRO = ts.pro_api(TOKEN)
PRO._DataApi__http_url = MAIN_URL


EMPTY_MARK = Path("/quantdata/zer0share/data/stock/block_trade/_confirmed_empty.json")


def missing_days() -> list[str]:
    con = duckdb.connect("/quantdata/zer0share/db/meta.duckdb", read_only=True)
    import datetime as _dt
    today = _dt.date.today().strftime("%Y-%m-%d")
    cal = con.execute(
        "SELECT DISTINCT cal_date FROM trade_cal "
        "WHERE exchange='SSE' AND is_open=1 AND cal_date >= DATE '2024-01-01' "
        f"AND cal_date <= DATE '{today}' "
        "ORDER BY cal_date").fetchall()
    con.close()
    have = {p.name.split("=")[1] for p in
            Path("/quantdata/zer0share/data/stock/block_trade").glob("date=*")}
    empty = set(json.loads(EMPTY_MARK.read_text())) if EMPTY_MARK.exists() else set()
    def norm(d):
        return d.strftime("%Y%m%d") if hasattr(d, "strftime") else str(d).replace("-", "")
    return [norm(d) for (d,) in cal if norm(d) not in have and norm(d) not in empty]


def fetch_day(d: str) -> pd.DataFrame | None:
    for attempt in range(3):
        try:
            df = PRO.block_trade(trade_date=d)
            return df
        except Exception as e:
            log(f"block_trade {d} attempt{attempt+1} err: {str(e)[:100]}")
            time.sleep(2 * (attempt + 1))
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    days = missing_days()
    log(f"block_trade missing days: {len(days)}"
        + (f" ({days[0]}..{days[-1]})" if days else ""))
    if args.dry_run:
        return 0
    ok = empty = fail = 0
    last_ok = None
    empty_days: list[str] = []
    t0 = time.time()
    for k, d in enumerate(days):
        df = fetch_day(d)
        if df is None:
            fail += 1
            continue
        if len(df) == 0:
            empty += 1
            empty_days.append(d)
            last_ok = d
            continue
        n = merge_partition("block_trade", df, "trade_date")
        ok += 1
        last_ok = d
        if (k + 1) % 25 == 0:
            log(f"progress {k+1}/{len(days)} ok={ok} empty={empty} fail={fail} "
                f"elapsed={time.time()-t0:.0f}s")
        time.sleep(0.15)  # 限速, 别把代理点打挂
    if empty_days:
        prev = set(json.loads(EMPTY_MARK.read_text())) if EMPTY_MARK.exists() else set()
        EMPTY_MARK.write_text(json.dumps(sorted(prev | set(empty_days))))
    if last_ok:
        update_meta("block_trade", last_ok)
    log(f"DONE ok={ok} empty={empty} fail={fail} elapsed={time.time()-t0:.0f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
