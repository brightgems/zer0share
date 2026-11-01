"""backfill share_float 缺失/被截断分区 (全历史 2016-01 ~ 今日).

两个缺陷叠加 (2026-11-01 探针实测):
  1) 旧 fetch_share_float 不走 offset 翻页, 接口单次封顶 6000 —— 解禁高峰日真实
     行数 11k~28k (20250922 全量翻页 = 26,379 行), 本地 24 个分区正好卡在 6000、
     无一超过 = **静默截断**。稀疏事件被截断会系统性扭曲事件研究。
  2) 2025-06 后大量交易日分区根本不存在 (探针: UPSTREAM_HAS_BUT_LOCAL_MISSING 231
     天 / 2025-06~2026-07, 单日最高 20,000+ 行)。上游有、本地无 = "数据缺口"。

本脚本: 逐交易日整日重取 (fetcher 已修翻页), 覆写写回。
  - 取哪些天: 交易日历 ∩ (无分区 ∪ 本地行数 >= 6000)。>=6000 保守地包含"恰好
    6000 行"的真值日 —— 整日覆写幂等, 多取无害。
  - REPLACE_WHOLE_DAY: share_float 同一天同一 ts_code 可有多行 (不同限售批次),
    按 (ts_code, float_date) 去重会删真实记录 -> 必须整日覆写。
  - 上游确认 0 行的日子: 不落分区, 记 _confirmed_empty.json, 下次跳过。
  - token 从 config/settings.toml 读, 不硬编码。

用法: /miniconda3/envs/quant/bin/python scripts/backfill_sharefloat.py [--dry-run]
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_all as BA  # noqa: E402
from backfill_all import TOKEN, MAIN_URL, log, merge_partition, update_meta  # noqa: E402

# 不改上游文件 (每日 cron 共用), 只在本进程注册。
BA.PART["share_float"] = ("stock", "share_float")
BA.REPLACE_WHOLE_DAY.add("share_float")

import tushare as ts  # noqa: F401  (backfill_all 已用; 此处仅保持一致)
from zer0share.fetcher import TushareFetcher


def _endpoints() -> list[str]:
    """候选 tushare 端点, 按优先级排序。

    缺陷背景 (2026-11-01 实测, 非推断): `MAIN_URL` (tl.kaixin8.top) 对 share_float
    的一批日期**确定性拒答** —— 16 个样本日 16 次全部 upstream_pool_exhausted,
    而 config/settings.toml 的 http_url (datahubco.com) 对同样 16 天 16 次全部成功
    (含 20261016=41,112 行 / 20261021=19,309 行 等高峰日)。
    因此错误码 `upstream_pool_exhausted` 是**误导性**的: 不是上游池饱和, 而是
    端点级路由差异。此前结论「等待 30s/45s 重试即可」(patient 脚本) 与
    「上游按日确定性拒绝, 客户端重试无效, 停止重试」(_upstream_gap.json)
    两者都只归因于时间/日期, 漏掉了端点维度 —— 133 天缺口因此被永久搁置。
    """
    urls: list[str] = []
    try:
        import re
        cands = [Path(__file__).resolve().parent.parent / "config" / "settings.toml",
                 Path("/git/zer0share/config/settings.toml")]
        for cand in cands:
            if cand.exists():
                txt = cand.read_text(encoding="utf-8", errors="ignore")
                # 取未被注释的第一条 http_url
                for line in txt.splitlines():
                    s = line.strip()
                    if s.startswith("#"):
                        continue
                    m = re.match(r'http_url\s*=\s*["\']([^"\']+)["\']', s)
                    if m:
                        urls.append(m.group(1).strip())
                        break
                break
    except Exception as e:
        log(f"WARN: 读 settings.toml http_url 失败 ({e})")
    for u in (MAIN_URL, "https://datahubco.com/api/tushare"):
        if u not in urls:
            urls.append(u)
    return urls


ENDPOINTS = _endpoints()
FETCHERS = [TushareFetcher(TOKEN, u) for u in ENDPOINTS]
FETCHER = FETCHERS[0]
log(f"share_float endpoints (priority order): {ENDPOINTS}")

TBL = Path("/quantdata/zer0share/data/stock/share_float")
EMPTY_MARK = TBL / "_confirmed_empty.json"
CAP = 6000  # 旧接口单次封顶 —— 本地正好 6000 行的分区一律视为可疑重取


def target_days() -> list[str]:
    con = duckdb.connect("/quantdata/zer0share/db/meta.duckdb", read_only=True)
    today = _dt.date.today().strftime("%Y-%m-%d")
    cal = con.execute(
        "SELECT DISTINCT cal_date FROM trade_cal "
        "WHERE exchange='SSE' AND is_open=1 AND cal_date >= DATE '2016-01-01' "
        f"AND cal_date <= DATE '{today}' "
        "ORDER BY cal_date").fetchall()
    con.close()

    def norm(d):
        return d.strftime("%Y%m%d") if hasattr(d, "strftime") else str(d).replace("-", "")

    have: dict[str, int] = {}
    for p in TBL.glob("date=*/data.parquet"):
        d = p.parent.name.split("=")[1]
        try:
            import pyarrow.parquet as pq
            have[d] = pq.ParquetFile(p).metadata.num_rows
        except Exception:
            have[d] = -1
    empty = set(json.loads(EMPTY_MARK.read_text())) if EMPTY_MARK.exists() else set()
    return [norm(d) for (d,) in cal
            if norm(d) not in empty and (norm(d) not in have or have[norm(d)] >= CAP)]


def fetch_day(d: str) -> pd.DataFrame | None:
    """按端点优先级取单日; 一个端点全败才换下一个。

    端点轮换是必需的 (见 _endpoints docstring): 主端点对该批日期恒失败, 备用端点恒成功。
    同一端点的 3 次重试仍保留 (应对真实的瞬时抖动)。
    """
    last: str = ""
    for ei, f in enumerate(FETCHERS):
        for attempt in range(3):
            try:
                # fetcher 已修: 内部 _fetch_paged 按 6000 封顶翻页到取不满
                df = f.fetch_share_float(d)
                if ei:
                    log(f"share_float {d} ok via endpoint#{ei} ({ENDPOINTS[ei]})"
                        f" after endpoint#0 failed")
                return df.drop_duplicates() if df is not None and len(df) else df
            except Exception as e:
                last = str(e)
                log(f"share_float {d} ep{ei} attempt{attempt+1} err: {last[:100]}")
                time.sleep(2 * (attempt + 1))
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    days = target_days()
    log(f"share_float target days: {len(days)}"
        + (f" ({days[0]}..{days[-1]})" if days else ""))
    if args.dry_run:
        return 0
    ok = empty = fail = trunc_fixed = 0
    last_ok = None
    empty_days: list[str] = []
    t0 = time.time()
    for k, d in enumerate(days):
        old = 0
        p = TBL / f"date={d}" / "data.parquet"
        if p.exists():
            try:
                import pyarrow.parquet as pq
                old = pq.ParquetFile(p).metadata.num_rows
            except Exception:
                old = 0
        df = fetch_day(d)
        if df is None:
            fail += 1
            continue
        if len(df) == 0:
            empty += 1
            empty_days.append(d)
            last_ok = d
            continue
        if old >= CAP and len(df) > old:
            trunc_fixed += 1
        merge_partition("share_float", df, "float_date")
        ok += 1
        last_ok = d
        if (k + 1) % 50 == 0:
            log(f"progress {k+1}/{len(days)} ok={ok} empty={empty} fail={fail} "
                f"trunc_fixed={trunc_fixed} elapsed={time.time()-t0:.0f}s")
        time.sleep(float(os.environ.get("SF_PACE_S", "0.15")))
    if empty_days:
        prev = set(json.loads(EMPTY_MARK.read_text())) if EMPTY_MARK.exists() else set()
        EMPTY_MARK.write_text(json.dumps(sorted(prev | set(empty_days))))
    if last_ok:
        update_meta("share_float", last_ok)
    log(f"DONE ok={ok} empty={empty} fail={fail} trunc_fixed={trunc_fixed} "
        f"elapsed={time.time()-t0:.0f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
