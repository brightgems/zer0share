"""share_float 大日子补漏: 当整日 offset 翻页不可用时改用 per-ts_code 翻页。

根因 (2026-11-02 探针实测, datahubco 端点):
  1) 上游硬上限 offset<=100000 (超过返回 [local_validation] "share_float offset
     must not exceed 100000")。fetch_share_float -> _fetch_paged(page_size=6000)
     对行数 >100k 的大日子必然撞上限 -> 抛错 -> 该日永久补不上。
  2) 整日翻页还有**重复行**问题: float_date=20240219 整日翻 102,489 行, 但
     唯一 (ts_code,float_date,holder_name,float_share,share_type) 只有 68,354 ——
     上游分页排序不稳定, 早期页的行会在后续页重复出现, 同时真值行数 136,656 里
     有 68k 从未出现在 100k 窗口内。
  per-ts_code 翻页是精确的 (实测 688693/688548/688671 逐票行数与整日一致,
  301533=13,656 才能拿全)。

用法: python scripts/sf_per_ticker_fallback.py <YYYYMMDD> [更多日期...]
  先整日翻页收集 ticker 集合 (忽略 offset 上限错误), 再逐票翻页取全, 去重后
  整日覆写 (REPLACE_WHOLE_DAY 语义)。
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_all as BA  # noqa: E402
from backfill_all import TOKEN, merge_partition, update_meta, log  # noqa: E402

BA.PART["share_float"] = ("stock", "share_float")
# merge_partition 对 share_float 必须整日替换: 同一天同一 ts_code 有多行 (不同持有人/
# 批次), _dedup_keys 会退化成 (ts_code, float_date) 把 6,681 行压成 6 行 (20251015 实测)。
BA.REPLACE_WHOLE_DAY.add("share_float")

import pandas as pd  # noqa: E402
import tushare as ts  # noqa: E402

KEY = ["ts_code", "float_date", "holder_name", "float_share", "share_type"]


def _pro():
    pro = ts.pro_api(TOKEN)
    pro._DataApi__http_url = "https://datahubco.com/api/tushare"
    return pro


def tickers_for_day(pro, day: str) -> set[str]:
    """整日翻页到 offset 上限, 收集出现的 ticker (不求行数正确, 只求覆盖)。"""
    out: set[str] = set()
    off = 0
    while off <= 100000:
        try:
            d = pro.share_float(float_date=day, limit=5000, offset=off)
        except Exception as e:
            log(f"{day} day-wide off={off} stop: {str(e)[:110]}")
            break
        n = 0 if d is None else len(d)
        if n:
            out |= set(d["ts_code"].tolist())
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
            log(f"{day} {code} off={off} ERR {str(e)[:110]}")
            time.sleep(3)
            break
        n = 0 if d is None else len(d)
        if n:
            parts.append(d)
        if n < 5000:
            break
        off += 5000
        time.sleep(0.05)
    if not parts:
        return None
    return pd.concat(parts, ignore_index=True)


def main() -> int:
    days = sys.argv[1:]
    if not days:
        print(__doc__)
        return 2
    pro = _pro()
    for day in days:
        codes = sorted(tickers_for_day(pro, day))
        log(f"{day} tickers from day-wide sweep: {len(codes)}")
        parts = []
        for i, c in enumerate(codes, 1):
            df = fetch_ticker(pro, day, c)
            if df is not None and len(df):
                parts.append(df)
                log(f"{day} {i}/{len(codes)} {c} rows={len(df)}")
            time.sleep(0.05)
        if not parts:
            log(f"{day} EMPTY upstream -> 记 confirmed_empty")
            continue
        df = pd.concat(parts, ignore_index=True)
        raw = len(df)
        # 只按**整行**去重: 同 (ts_code,float_date,float_share,holder_name,share_type)
        # 可出现多行且仅 ann_date 不同 —— 那是真实记录 (同一持有人多次公告/多批次),
        # 按 5-key 去重会把它们静默删掉 (20251015 实测 13,327 -> 6,681, 20240219
        # 单票 301533 13,656 -> 6,829)。上游分页本身会重复投放整行, 所以整行去重
        # 是必需的。
        full = df.drop_duplicates()
        log(f"{day} raw={raw} full_row_dedup={len(full)} "
            f"codes={full['ts_code'].nunique()}")
        merge_partition("share_float", full, "float_date")
        update_meta("share_float", day)
        log(f"{day} MERGED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())