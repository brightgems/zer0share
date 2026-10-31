"""zer0share 全量回补 — 用实测确认的查询方式回补 26 张批量表.

为什么不用 `zer0share sync --all --include-missing`:
  1. BatchSyncJob 把 weekly/monthly 注册为 kind="stock"(逐只), 但它们
     实测支持 trade_date(一次 ~5500 只) —— 逐只会是 5917 次请求/表.
  2. 财报类表 (income/cashflow/...) 走 kind="stock" 时把 start~end 整段
     塞进单次请求, 而该接口 >1 年即报 date_range_too_large → 全量回补会
     全部失败. 实测 `ts_code` 单参数返回全部历史, 才是可行路径.
  3. 本代理点不支持 period=/end_date= 批量模式 (invalid_params), 所以
     财报类只能逐只.

本脚本按"表 → 查询方式"分派, 直接 merge 进 catalog 规范分区布局,
并更新 meta 水位线 (供每日 cron 保持增量).

用法:
  python backfill_all.py --tables moneyflow,margin_detail --workers 8
  python backfill_all.py --all --workers 12
  python backfill_all.py --all --dry-run
  python backfill_all.py --all --resume        # 跳过已完整表
"""
from __future__ import annotations

import argparse
import glob
import os
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow.parquet as pq
import tushare as ts

DATA = Path("/quantdata/zer0share/data")
DB = Path("/quantdata/zer0share/db/meta.duckdb")
LOG = Path("/quantdata/zer0share/logs/backfill.log")

def _load_token() -> str:
    """从 config/settings.toml 或环境变量取 token —— 绝不硬编码进仓库。"""
    env = os.environ.get("TUSHARE_TOKEN")
    if env:
        return env.strip()
    for cand in (Path(__file__).resolve().parent.parent / "config" / "settings.toml",
                 Path("/git/zer0share/config/settings.toml")):
        if cand.exists():
            import re
            txt = cand.read_text(encoding="utf-8", errors="ignore")
            m = re.search(r'token\s*=\s*["\']([^"\']+)["\']', txt)
            if m:
                return m.group(1).strip()
    raise SystemExit("找不到 Tushare token: 设 TUSHARE_TOKEN 或写 config/settings.toml")


TOKEN = _load_token()
MAIN_URL = "https://tl.kaixin8.top/tushare/sdk"    # 主端点: 积分多

_print_lock = threading.Lock()


def log(msg: str) -> None:
    ts_str = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"{ts_str} | {msg}"
    with _print_lock:
        print(line, flush=True)
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")


# ---------------------------------------------------------------- 分区路径
PART = {
    "moneyflow": ("stock", "moneyflow"),
    "margin_detail": ("stock", "margin_detail"),
    "hk_hold": ("stock", "hk_hold"),
    "top_list": ("stock", "top_list"),
    "top_inst": ("stock", "top_inst"),
    "index_dailybasic": ("index", "index_dailybasic"),
    "cb_daily": ("stock", "cb_daily"),
    "shibor": ("macro", "shibor"),
    "repurchase": ("macro", "repurchase"),
    "weekly": ("stock", "weekly"),
    "monthly": ("stock", "monthly"),
    "income": ("stock", "income"),
    "balancesheet": ("stock", "balancesheet"),
    "cashflow": ("stock", "cashflow"),
    "fina_indicator": ("stock", "fina_indicator"),
    "dividend": ("stock", "dividend"),
    "stk_holdernumber": ("stock", "stk_holdernumber"),
    "top10_holders": ("stock", "top10_holders"),
    "top10_floatholders": ("stock", "top10_floatholders"),
    "stk_managers": ("stock", "stk_managers"),
    "stk_rewards": ("stock", "stk_rewards"),
    "forecast":         ("stock", "forecast"),
    "fund_portfolio":   ("codelist", "fund_portfolio"),
    "cb_basic":         ("codelist", "cb_basic"),
    "fund_share":       ("fund", "fund_share"),
    "repo_daily":       ("macro", "repo_daily"),
}

# 表 -> (模式, 主日期列, 起始日)
#   bdate   按交易日逐日 trade_date= (一次全市场)
#   window  一次 start/end 窗口取回
#   stock   逐只 ts_code= (返回该股全部历史)
#   snapshot 一次性快照
SPEC = {
    "moneyflow":        ("bdate", "trade_date", "20100101"),
    "margin_detail":    ("bdate", "trade_date", "20100331"),
    "hk_hold":          ("bdate", "trade_date", "20170601"),
    "top_list":         ("bdate", "trade_date", "20050101"),
    "top_inst":         ("bdate", "trade_date", "20050101"),
    "index_dailybasic": ("bdate", "trade_date", "20040101"),
    "cb_daily":         ("bdate", "trade_date", "20180101"),
    "shibor":           ("window", "date",      "20061008"),
    "repurchase":       ("window", "ann_date",  "20050101"),
    "weekly":           ("bdate", "trade_date", "20100101"),
    "monthly":          ("bdate", "trade_date", "20100101"),
    "income":           ("stock", "end_date",   "19900101"),
    "balancesheet":     ("stock", "end_date",   "19900101"),
    "cashflow":         ("stock", "end_date",   "19900101"),
    "fina_indicator":   ("stock", "end_date",   "19900101"),
    "dividend":         ("stock", "end_date",   "19900101"),
    "stk_holdernumber": ("stock", "end_date",   "19900101"),
    "top10_holders":    ("stock", "end_date",   "19900101"),
    "top10_floatholders":("stock", "end_date",  "19900101"),
    "stk_managers":     ("stock", "ann_date",   "19900101"),
    "stk_rewards":      ("stock", "end_date",   "19900101"),
    "forecast":         ("stock", "end_date",   "19900101"),
    "fund_portfolio": ("codelist", "end_date",   "19900101"),
    "cb_basic":         ("codelist", "list_date", "19900101"),
    "fund_share":       ("bdate", "trade_date", "20100101"),
    "repo_daily":       ("bdate", "trade_date", "20100101"),
}


# ---------------------------------------------------------------- 工具
def part_dir(table: str) -> Path:
    return DATA.joinpath(*PART[table])


def _pro():
    p = ts.pro_api(TOKEN)
    p._DataApi__http_url = MAIN_URL
    return p


# ---------------------------------------------------------------- 去重主键
# 不是所有表都是 (ts_code, date): top_list 同一天同一只可能有多行 (一行一档
# 上榜原因), top_inst 一行一个席位. 用错主键会在回补/重跑时静默删掉真实记录
# —— 实测 top_list 单日 79 行里有 13 行是同 (ts_code,trade_date) 重复,
# top_inst 838 行里 772 行重复。这两张表追加 exalter/reason 才唯一。
# top_inst / top_list 没有唯一键 —— 实测 top_inst 即使
# (ts_code, trade_date, exalter, side) 仍有 190/838 行重复, top_list
# (ts_code, trade_date, reason) 也有残留重复。按"虚拟主键"去重会静默删掉
# 真实记录, 所以这两张表走 REPLACE: 每次写入整日覆盖, 不做跨行去重。
REPLACE_WHOLE_DAY = {"top_list", "top_inst", "repurchase", "fund_portfolio",
                     "top10_holders", "top10_floatholders", "stk_managers",
                     "stk_rewards"}

DEDUP_KEYS = {
    "shibor":       ["date"],
    "fund_share":   ["ts_code", "trade_date", "fund_type"],
    "forecast":     ["ts_code", "end_date"],
    "cb_basic":     ["ts_code"],
}
DEFAULT_DUP_KINDS = {"date": ["date"], "trade_date": ["trade_date"]}

# merge_partition 是"读旧分区 → 拼新行 → 整体覆写"的 read-modify-write。
# run_stock 用 12 个线程并发跑 5917 只股票, 而它们共享同一批 date=* 分区
# (一只股票的历史落在几十个报告期分区里), 没有锁就会互相覆盖:
# 实测 income 总行数在 48,360 → 39,765 → 40,363 之间来回跳, 即丢失数据。
# 按分区路径加锁: 不同分区仍可并行, 同一分区串行。
_PARTLOCKS: dict[str, threading.Lock] = {}
_PARTLOCKS_GUARD = threading.Lock()


def _part_lock(path: str) -> threading.Lock:
    with _PARTLOCKS_GUARD:
        lk = _PARTLOCKS.get(path)
        if lk is None:
            lk = threading.Lock()
            _PARTLOCKS[path] = lk
        return lk


def _dedup_keys(df: pd.DataFrame, date_col: str, table: str = "") -> list[str]:
    """返回该表业务主键 (列必须在 df 里存在才生效)。"""
    want = DEDUP_KEYS.get(table)
    if want:
        keys = [c for c in want if c in df.columns]
        if keys:
            return keys
    keys = []
    if "ts_code" in df.columns:
        keys.append("ts_code")
    if date_col in df.columns:
        keys.append(date_col)
    return keys


def merge_partition(table: str, df: pd.DataFrame, date_col: str) -> int:
    """按 date=* 合并写入 (与 storage.DailyPartitionStore.merge 同语义)."""
    if df is None or len(df) == 0 or date_col not in df.columns:
        return 0
    df = df.copy()
    # 日期列收敛 (与 storage.coerce_date_dtypes 同一契约): 全新分区走 else 分支
    # 时裸落接口 dtype, 是 dtype 漂移的唯一入口 —— 同列在 A 分区 Int64、B 分区
    # String 会让全表 glob 真物化炸 SchemaError。
    try:
        from zer0share.storage import coerce_date_dtypes
        df = coerce_date_dtypes(df)
    except Exception:
        pass
    dcol = df[date_col].astype(str).str.replace("-", "", regex=False).str.slice(0, 8)
    df["__d"] = dcol
    keys = _dedup_keys(df, date_col, table)
    root = part_dir(table)
    wrote = 0
    for d, grp in df.groupby("__d", sort=True):
        grp = grp.drop(columns=["__d"])
        fp = root / f"date={d}" / "data.parquet"
        fp.parent.mkdir(parents=True, exist_ok=True)
        # 同一分区的 read-modify-write 必须串行 (见 _part_lock 注释)
        with _part_lock(str(fp)):
            if fp.exists() and table not in REPLACE_WHOLE_DAY:
                try:
                    old = pq.read_table(fp).to_pandas()
                    # 对齐列集合 (旧分区为准)
                    for c in old.columns:
                        if c not in grp.columns:
                            grp[c] = None
                    grp = grp[[c for c in old.columns if c in grp.columns] +
                              [c for c in grp.columns if c not in old.columns]]
                    for c in grp.columns:
                        if c in old.columns and str(old[c].dtype) != str(grp[c].dtype):
                            try:
                                grp[c] = grp[c].astype(old[c].dtype)
                            except Exception:
                                pass
                    merged = pd.concat([old, grp], ignore_index=True)
                    if keys:
                        merged = merged.drop_duplicates(subset=keys, keep="last")
                except Exception:
                    merged = grp
            else:
                # 无唯一键的表: 整日替换, 不 concat 旧数据 (否则重复行累加)
                merged = grp
            tmp = fp.with_suffix(".parquet.tmp")
            import pyarrow as pa
            pq.write_table(pa.Table.from_pandas(merged, preserve_index=False), tmp,
                           row_group_size=1_000_000)
            os.replace(tmp, fp)
        wrote += 1
    return wrote


def update_meta(table: str, last_date: str) -> None:
    try:
        con = duckdb.connect(str(DB))
        con.execute("""CREATE TABLE IF NOT EXISTS sync_meta (
            table_name VARCHAR PRIMARY KEY, last_date DATE, updated_at TIMESTAMP)""")
        con.execute("""INSERT INTO sync_meta VALUES (?, ?, now())
            ON CONFLICT (table_name) DO UPDATE SET
            last_date=excluded.last_date, updated_at=excluded.updated_at""",
                    [table, f"{last_date[:4]}-{last_date[4:6]}-{last_date[6:8]}"])
        con.close()
    except Exception as e:
        log(f"  ⚠️ {table}: meta 更新失败 {e}")


def fetch_retry(api: str, params: dict, tries: int = 4):
    """带退避重试的单次请求 (该代理 ~15% 瞬时失败)."""
    last = None
    for i in range(tries):
        try:
            p = _pro()
            df = getattr(p, api)(**params)
            return df, None
        except Exception as e:
            last = e
            msg = str(e)
            if "date_range_too_large" in msg or "invalid_params" in msg:
                return None, msg            # 参数问题, 重试无意义
            time.sleep(min(2 ** i * 3, 25))
    return None, str(last)[:160]


def trading_days(start: str, end: str) -> list[str]:
    # DISTINCT 是必须的: trade_cal 分区里 7 个交易所 (SSE/SZSE/SHFE/DCE/CZCE/
    # CFFEX/INE) 各写了一份, 不去重会返回 50540 行而实际仅 8867 个交易日,
    # 同一天被重复请求 ~7 次 —— moneyflow 因此以为有 26775 天要拉。
    con = duckdb.connect()
    rows = con.execute("""
        select distinct cast(cal_date as varchar) from
        read_parquet('/quantdata/zer0share/data/stock/trade_cal/**/*.parquet')
        where is_open = true and cast(cal_date as varchar) between ? and ?
        order by 1
    """, [start, end]).fetchall()
    con.close()
    return [r[0] for r in rows]


def load_codes() -> list[str]:
    con = duckdb.connect()
    rows = con.execute(
        "select distinct ts_code from read_parquet("
        "'/quantdata/zer0share/data/stock/basic/data.parquet') order by 1").fetchall()
    con.close()
    return [r[0] for r in rows if r[0]]


def existing_days(table: str) -> set[str]:
    root = part_dir(table)
    out = set()
    for p in glob.glob(str(root / "date=*")):
        out.add(os.path.basename(p)[5:])
    return out


def coverage(table: str) -> tuple[int, int, str | None, str | None]:
    root = part_dir(table)
    files = glob.glob(str(root / "date=*" / "data.parquet"))
    if not files:
        return 0, 0, None, None
    rows = 0
    for f in files:
        try:
            rows += pq.read_metadata(f).num_rows
        except Exception:
            pass
    ds = sorted(os.path.basename(os.path.dirname(f))[5:] for f in files)
    return len(files), rows, ds[0], ds[-1]


# ---------------------------------------------------------------- 三种模式
def run_bdate(table: str, workers: int, end_date: str) -> dict:
    _, date_col, start = SPEC[table]
    have = existing_days(table)
    # 有些表历史起点远晚于 SPEC 里的 start (top_inst 实际 2012 才有数据,
    # top_list 2005 起)。若只用 start 比较, 每次 --resume 都会把
    # "该表诞生之前"的日期当缺口重新请求一遍, 全是 0 行 —— 白跑十几分钟。
    # 用已覆盖的最早分区日作为实际下界。
    lo = start
    if have:
        first = min(have)
        if first > lo:
            lo = first
    days = trading_days(lo, end_date)
    todo = [d for d in days if d not in have]
    total, done, rows_ok, errs = len(todo), 0, 0, {}
    log(f"{table}: bdate 需补 {total}/{len(days)} 天 (已有 {len(have)})")
    if not todo:
        return {"table": table, "ok": True, "rows": 0, "days": 0}
    lock = threading.Lock()

    def work(d):
        df, err = fetch_retry(table, {"trade_date": d})
        if err:
            with lock:
                k = err[:40]
                errs[k] = errs.get(k, 0) + 1
            return d, 0
        n = 0 if df is None else len(df)
        if n:
            merge_partition(table, df, date_col)
        return d, n

    t0 = time.time()
    with ThreadPoolExecutor(workers) as ex:
        futs = {ex.submit(work, d): d for d in todo}
        for i, f in enumerate(as_completed(futs), 1):
            d, n = f.result()
            done += 1
            rows_ok += n
            if i % 100 == 0 or i == total:
                el = time.time() - t0
                rate = i / el if el else 0
                eta = (total - i) / rate / 60 if rate else 0
                log(f"{table}: {i}/{total} 天, {rows_ok:,} 行, "
                    f"{rate:.1f} 天/s, ETA {eta:.0f}min, err={sum(errs.values())}")
    if done:
        update_meta(table, max(todo) if todo else "")
    log(f"{table}: bdate 完成 {done} 天 {rows_ok:,} 行, 耗时 {(time.time()-t0)/60:.1f}min, 错误 {errs}")
    return {"table": table, "ok": not errs or done > total * 0.9, "rows": rows_ok,
            "days": done, "errs": errs}


def run_window(table: str, workers: int, end_date: str) -> dict:
    _, date_col, start = SPEC[table]
    # 按年切窗口, 避免单次过大
    log(f"{table}: window {start}~{end_date}")
    total_rows, wrote = 0, 0
    years = list(range(int(start[:4]), int(end_date[:4]) + 1))
    for y in years:
        s = max(f"{y}0101", start)
        e = min(f"{y}1231", end_date)
        df, err = fetch_retry(table, {"start_date": s, "end_date": e}, tries=3)
        if err:
            log(f"  {table} {y}: 失败 {err[:100]}")
            continue
        n = 0 if df is None else len(df)
        if n:
            wrote += merge_partition(table, df, date_col)
            total_rows += n
    update_meta(table, end_date)
    log(f"{table}: window 完成 {total_rows:,} 行 → {wrote} 分区")
    return {"table": table, "ok": True, "rows": total_rows, "days": wrote}


def run_stock(table: str, workers: int, end_date: str) -> dict:
    return _run_per_code(table, workers, end_date, load_codes())


# 有些表只能按 ts_code 单点查, 但"该查哪些代码"来自另一张表:
#   cb_basic     -> cb_daily 里出现过的可转债 (~1006 只)
#   fund_portfolio -> fund_share 里出现过的基金 (~28691 只)
# 这两个接口都不支持 list_date/exchange 之类的批量参数 (实测 invalid_params),
# 所以只能从已有表里借代码列表, 再逐只拉。
CODELIST_SOURCE = {
    "cb_basic":       "/quantdata/zer0share/data/stock/cb_daily/**/*.parquet",
    "fund_portfolio": "/quantdata/zer0share/data/fund/fund_share/**/*.parquet",
}


def load_codes_from(glob_pat: str) -> list[str]:
    con = duckdb.connect()
    rows = con.execute(
        f"select distinct ts_code from read_parquet('{glob_pat}') "
        "where ts_code is not null order by 1").fetchall()
    con.close()
    return [r[0] for r in rows if r[0]]


def run_codelist(table: str, workers: int, end_date: str) -> dict:
    pat = CODELIST_SOURCE[table]
    codes = load_codes_from(pat)
    log(f"{table}: codelist 从 {pat.split('/')[-2]} 借到 {len(codes)} 个代码")
    return _run_per_code(table, workers, end_date, codes)


def _run_per_code(table: str, workers: int, end_date: str, codes: list[str]) -> dict:
    _, date_col, _s = SPEC[table]
    total, rows_ok, errs, empty = len(codes), 0, {}, 0
    log(f"{table}: 逐只 {total} 只 (ts_code 单参数=全历史)")
    lock = threading.Lock()
    t0 = time.time()
    buf: list[pd.DataFrame] = []
    BATCH = 200          # 攒够 200 只再统一落盘, 避免 12 线程争抢同一批
                         # date=* 分区 (5917 只的历史都落在同样的 ~80 个报告期
                         # 分区里, 逐只写会让锁成为瓶颈, 且旧实现的并发
                         # read-modify-write 会互相覆盖 —— 实测 income 行数抖动)

    def work(c):
        df, err = fetch_retry(table, {"ts_code": c}, tries=3)
        if err:
            with lock:
                k = err[:40]
                errs[k] = errs.get(k, 0) + 1
            return None
        return df if (df is not None and len(df)) else None

    done = 0
    def flush():
        nonlocal buf, rows_ok
        if not buf:
            return
        big = pd.concat(buf, ignore_index=True)
        n = len(big)
        buf = []
        merge_partition(table, big, date_col)   # 单线程写, 天然无竞争
        rows_ok += n

    with ThreadPoolExecutor(workers) as ex:
        futs = {ex.submit(work, c): c for c in codes}
        for i, f in enumerate(as_completed(futs), 1):
            df = f.result()
            done += 1
            if df is None:
                empty += 1
            else:
                buf.append(df)
            if len(buf) >= BATCH:
                flush()
            if i % 200 == 0 or i == total:
                el = time.time() - t0
                rate = i / el if el else 0
                eta = (total - i) / rate / 60 if rate else 0
                log(f"{table}: {i}/{total} 只, {rows_ok:,} 行, "
                    f"{rate:.1f} 只/s, ETA {eta:.0f}min, empty={empty}, err={sum(errs.values())}")
    flush()
    update_meta(table, end_date)
    log(f"{table}: 完成 {total} 只 {rows_ok:,} 行, "
        f"耗时 {(time.time()-t0)/60:.1f}min, empty={empty}, errs={errs}")
    return {"table": table, "ok": True, "rows": rows_ok, "days": total, "errs": errs}


def run_snapshot(table: str, workers: int, end_date: str) -> dict:
    _, date_col, _s = SPEC[table]
    df, err = fetch_retry(table, {"ts_code": "110059.SH"}, tries=3)
    if err:
        log(f"{table}: snapshot 失败 {err[:120]}")
        return {"table": table, "ok": False, "rows": 0, "days": 0}
    n = 0 if df is None else len(df)
    wrote = merge_partition(table, df, date_col) if n else 0
    log(f"{table}: snapshot {n:,} 行 → {wrote} 分区")
    return {"table": table, "ok": n > 0, "rows": n, "days": wrote}


RUNNERS = {"bdate": run_bdate, "window": run_window,
           "stock": run_stock, "snapshot": run_snapshot,
           "codelist": run_codelist}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tables", default="")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--end-date", default=time.strftime("%Y%m%d"))
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--resume", action="store_true", help="跳过已有数据的表")
    args = ap.parse_args()

    if args.all:
        tables = list(SPEC)
    elif args.tables:
        tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    else:
        log("需要 --all 或 --tables")
        sys.exit(2)
    bad = [t for t in tables if t not in SPEC]
    if bad:
        log(f"未知表: {bad}")
        sys.exit(2)

    log(f"===== 回补开始: {len(tables)} 张表, workers={args.workers}, "
        f"end={args.end_date} =====")
    if args.dry_run:
        for t in tables:
            mode, dc, start = SPEC[t]
            n, rows, d0, d1 = coverage(t)
            log(f"  [dry] {t:<20} mode={mode:<8} start={start} "
                f"已有 {n} 分区 / {rows:,} 行 ({d0}~{d1})")
        return

    results = []
    t_all = time.time()
    # 数据本身稀疏的表 (weekly 只有周五分区, monthly 只有月末分区), 覆盖率用
    # 最后分区日期比较会永远判定"没跑完", 导致 --resume 每小时重拉一堆空日期。
    # 给它们一个容忍窗口: 最后分区落在 end_date 之前 N 天内即算完成。
    RESUME_SLACK = {"weekly": 10, "monthly": 35}
    for t in tables:
        if args.resume:
            n, rows, d0, d1 = coverage(t)
            if n > 0 and d1:
                slack = RESUME_SLACK.get(t, 0)
                if slack:
                    try:
                        from datetime import date, timedelta
                        last = date(int(d1[:4]), int(d1[4:6]), int(d1[6:8]))
                        endd = date(int(args.end_date[:4]), int(args.end_date[4:6]),
                                    int(args.end_date[6:8]))
                        if (endd - last).days <= slack:
                            log(f"⏭ {t}: 已有数据到 {d1} (稀疏表容忍 {slack} 天), resume 跳过")
                            continue
                    except Exception:
                        pass
                elif d1 >= args.end_date[:8]:
                    log(f"⏭ {t}: 已有数据到 {d1}, resume 跳过")
                    continue
        mode = SPEC[t][0]
        try:
            r = RUNNERS[mode](t, args.workers, args.end_date)
        except Exception as e:
            log(f"❌ {t}: {type(e).__name__}: {e}")
            log(traceback.format_exc()[:800])
            r = {"table": t, "ok": False, "rows": 0, "days": 0, "err": str(e)[:120]}
        results.append(r)
        n, rows, d0, d1 = coverage(t)
        log(f"  ✔ {t}: 分区 {n}, 行 {rows:,}, 覆盖 {d0}~{d1}")

    log(f"===== 回补结束, 总耗时 {(time.time()-t_all)/3600:.2f}h =====")
    for r in results:
        log(f"  {r.get('ok') and 'OK ' or 'ERR'} {r['table']:<20} "
            f"rows={r.get('rows',0):,} units={r.get('days',0)}")


if __name__ == "__main__":
    main()
