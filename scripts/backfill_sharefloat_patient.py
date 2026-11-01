#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""share_float 缺口耐心补漏 — 专治 upstream_pool_exhausted。

pass3/pass4 的失败是客户端节奏错配: fetch_day 内建 3 次退避最长 ~7s, 上游明确
要求等 30s; 两遍共 10 小时里同样 133 天反复至少 6 连败, 与数据本身无关
(间隔数秒后单日拉 20240301=14,564 行 / 20260115=66 行均成功 = 上游池周期性
饱和, 非按日封禁)。

策略: 只打真实缺失日, 每次失败后等 PATIENT_S (默认 45s), 单日每轮 tries 次;
整轮扫完没清零就再扫, 直到 max_rounds 用尽。写入路径与主脚本一致
(merge_partition 整日覆写 + EMPTY_MARK + update_meta), 幂等。
用法: SF_PATIENT_S=45 python -u scripts/backfill_sharefloat_patient.py [--max-rounds 3]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backfill_sharefloat as SF  # noqa: E402
from backfill_all import log, merge_partition, update_meta  # noqa: E402

PATIENT_S = float(os.environ.get('SF_PATIENT_S', '45'))


def real_missing() -> list[str]:
    today = time.strftime('%Y-%m-%d')
    con = duckdb.connect('/quantdata/zer0share/db/meta.duckdb', read_only=True)
    # 上界=今天: trade_cal 含未来日历 (到 2026-12), 否则未来日被算成"缺口" (实测虚报 44 天)
    cal = [str(r[0]).replace('-', '') for r in con.execute(
        "select cal_date from trade_cal where is_open=1 "
        "and cal_date>='2016-01-01' and cal_date<=? order by 1", [today]).fetchall()]
    con.close()
    have = {p.name.split('=')[1] for p in SF.TBL.glob('date=*')}
    empty = set()
    if SF.EMPTY_MARK.exists():
        empty = {str(e).replace('-', '') for e in json.loads(SF.EMPTY_MARK.read_text())}
    return [d for d in cal if d not in have and d not in empty]


def one_day(d: str, tries: int) -> str:
    """返回 'ok' | 'empty' | 'fail'。不 sleep 前台节奏, 失败 sleep 在调用方。

    端点轮换 (2026-11-01 实测): 单个端点对特定日期可能**确定性拒答**
    (MAIN_URL 对 16/16 样本日全败, settings.toml 端点对同样 16 天 16/16 全成)。
    故逐端点尝试, 而非在单一端点上等到天亮。
    """
    for k in range(tries):
        for f in SF.FETCHERS:
            try:
                df = f.fetch_share_float(d)
                df = df.drop_duplicates() if df is not None and len(df) else df
                if df is None:
                    raise RuntimeError('fetch returned None')
                if len(df) == 0:
                    return 'empty'
                merge_partition('share_float', df, 'float_date')
                update_meta('share_float', d)
                return 'ok'
            except Exception as e:
                log(f"  {d} try {k+1}/{tries} err: {str(e)[:90]}")
        time.sleep(PATIENT_S)
    return 'fail'


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--max-rounds', type=int, default=3)
    ap.add_argument('--tries', type=int, default=3, help='单日每轮尝试次数')
    args = ap.parse_args()
    t0 = time.time()
    empty_days: list[str] = []
    for rnd in range(1, args.max_rounds + 1):
        miss = real_missing()
        log(f'patient round {rnd}: {len(miss)} real-missing days')
        if not miss:
            log('patient: ZERO gaps — done')
            break
        ok = fail = empty = 0
        for i, d in enumerate(miss, 1):
            r = one_day(d, args.tries)
            ok += r == 'ok'
            empty += r == 'empty'
            fail += r == 'fail'
            if r == 'empty':
                empty_days.append(d)
            if i % 20 == 0 or r != 'fail':
                log(f'  progress {i}/{len(miss)} ok={ok} empty={empty} fail={fail} '
                    f'elapsed={time.time()-t0:.0f}s')
            time.sleep(5)
        log(f'patient round {rnd} done: ok={ok} empty={empty} fail={fail} '
            f'elapsed={time.time()-t0:.0f}s')
    if empty_days:
        prev = set(json.loads(SF.EMPTY_MARK.read_text())) if SF.EMPTY_MARK.exists() else set()
        SF.EMPTY_MARK.write_text(json.dumps(sorted(prev | set(empty_days))))
    left = real_missing()
    log(f'PATIENT FINAL: remaining gaps = {len(left)}')
    return 0 if not left else 1


if __name__ == '__main__':
    raise SystemExit(main())
