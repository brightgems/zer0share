"""share_float 历史分区 per-ticker 真值对照 (批量体检)。

对候选日逐 ts_code 翻页取上游真值 (整行去重), 与本地对比:
  - truth_rows > local_dedup_rows -> MISSING (静默丢行, 需落盘重取)
  - local_raw > local_dedup       -> DISK_DUP (本地含重复投放行)
  - 本地无分区但上游有行          -> NO_PARTITION
只读不写盘。结果逐行追加 CSV, 可断点续跑 (跳过已验证日)。

用法: python sf_batch_verify.py <candidates.csv含day列> <out.csv> [--limit N]
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, '/git/zer0share/scripts')
import backfill_all as BA  # noqa: E402
from backfill_all import TOKEN, log  # noqa: E402

import pandas as pd  # noqa: E402
import polars as pl  # noqa: E402
import tushare as ts  # noqa: E402

TBL = Path('/quantdata/zer0share/data/stock/share_float')


def _pro():
    pro = ts.pro_api(TOKEN)
    pro._DataApi__http_url = 'https://datahubco.com/api/tushare'
    return pro


def day_codes(pro, day: str, local_codes: set[str]) -> set[str]:
    """本地 ticker 集 + 整日扫补充 (本地可能整票缺失)。"""
    out = set(local_codes)
    off = 0
    while off <= 100000:
        try:
            d = pro.share_float(float_date=day, limit=5000, offset=off)
        except Exception:
            break
        n = 0 if d is None else len(d)
        if n:
            out |= set(d['ts_code'].tolist())
        if n < 5000:
            break
        off += 5000
        time.sleep(0.05)
    return out


def fetch_ticker(pro, day: str, code: str) -> pd.DataFrame | None:
    parts = []
    off = 0
    while off <= 100000:
        try:
            d = pro.share_float(ts_code=code, float_date=day, limit=5000, offset=off)
        except Exception as e:
            log(f'{day} {code} off={off} ERR {str(e)[:100]}')
            time.sleep(3)
            # 重试一次
            try:
                d = pro.share_float(ts_code=code, float_date=day, limit=5000, offset=off)
            except Exception:
                break
        n = 0 if d is None else len(d)
        if n:
            parts.append(d)
        if n < 5000:
            break
        off += 5000
        time.sleep(0.03)
    return pd.concat(parts, ignore_index=True) if parts else None


def verify_day(pro, day: str) -> dict:
    p = TBL / f'date={day}' / 'data.parquet'
    local_codes: set[str] = set()
    local_raw = 0
    local_dedup = 0
    if p.exists():
        lf = pl.read_parquet(p)
        local_raw = lf.height
        local_dedup = lf.unique().height
        local_codes = set(lf['ts_code'].unique().to_list())

    codes = day_codes(pro, day, local_codes)
    parts = []
    for c in sorted(codes):
        df = fetch_ticker(pro, day, c)
        if df is not None and len(df):
            parts.append(df)
        time.sleep(0.03)
    truth = pd.concat(parts, ignore_index=True).drop_duplicates() if parts else pd.DataFrame()
    truth_rows = len(truth)
    truth_codes = int(truth['ts_code'].nunique()) if truth_rows else 0

    flag = 'OK'
    if truth_rows > local_dedup:
        flag = 'MISSING'
    elif local_raw > local_dedup:
        flag = 'DISK_DUP'
    elif not p.exists() and truth_rows == 0:
        flag = 'EMPTY_BOTH'
    elif truth_codes > len(local_codes):
        flag = 'MISSING_CODES'
    return {'day': day, 'local_raw': local_raw, 'local_dedup': local_dedup,
            'truth_rows': truth_rows, 'delta': truth_rows - local_dedup,
            'local_codes': len(local_codes), 'truth_codes': truth_codes, 'flag': flag}


def main() -> int:
    cand_csv, out_csv = Path(sys.argv[1]), Path(sys.argv[2])
    days = pd.read_csv(cand_csv, dtype={'day': str})['day'].tolist()
    done = set()
    if out_csv.exists():
        done = set(pd.read_csv(out_csv, dtype={'day': str})['day'].tolist())
    pro = _pro()
    t0 = time.time()
    for i, day in enumerate(days):
        if day in done:
            continue
        try:
            r = verify_day(pro, day)
        except Exception as e:
            r = {'day': day, 'flag': f'ERROR:{str(e)[:80]}'}
        new = not out_csv.exists()
        pd.DataFrame([r]).to_csv(out_csv, mode='a', header=new, index=False)
        log(f'[{i+1}/{len(days)}] {r}')
        time.sleep(0.1)
    log(f'batch verify done in {time.time()-t0:.0f}s -> {out_csv}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
