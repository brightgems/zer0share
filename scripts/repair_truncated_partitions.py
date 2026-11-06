"""修复「上游返回残页却写出权威分区」的截断分区 (2026-11-06 t115)。

背景
----
DailySyncJob 每写完一个分区就把游标推进, 且 `store.exists(date)` 使次日整表
跳过该日 —— 一旦上游某次只返回残页 (实测: adj_factor 20261103 只回 3 行,
20261104 回 6 行; daily_kline 20261104 回满页 5000 行=被上游截断), 这个残页
分区就永久固化, 无任何告警。

用法 (显式指定表与日期, 不做任何自动推断 —— 修复必须是受控的):

    python scripts/repair_truncated_partitions.py \
        --table adj_factor --dates 20261103,20261104 \
        --table daily_kline --dates 20261104
    # 只体检不落盘:
    python scripts/repair_truncated_partitions.py --table adj_factor --dates 20261103 --dry-run

判定
----
取该表**最近一个已存在的分区**的 distinct ts_code 数作参照 (无 ts_code 列的表
不做比例判定, 直接按「新数据行数 >= 旧行数」判)。新数据覆盖率 >= MIN_COVERAGE
才允许覆盖写, 否则拒绝 (宁可不修也不写坏数据)。

写入走 tmp + os.replace, 先备份旧文件到 <table>/<date>/data.parquet.bak-<ts>。
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import shutil
import sys
from pathlib import Path

import pyarrow.parquet as pq
from loguru import logger

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zer0share.config import load_config  # noqa: E402
from zer0share.fetcher import TushareFetcher  # noqa: E402
from zer0share.storage import DailyPartitionStore, coerce_date_dtypes  # noqa: E402
import pyarrow as pa  # noqa: E402

MIN_COVERAGE = 0.90       # 新数据 distinct code 数 / 参照分区 code 数
MIN_REF_ROWS = 100        # 参照分区行数下限 (太小则比例判定不可靠)

# 比例判据只对"稠密"表成立 (每交易日全市场都有行)。事件型/稀疏表 (block_trade
# 大宗交易、stock_st、suspend_d、stk_limit) 的 distinct code 数天然逐日大幅波动,
# 用比例判据会误杀 —— 只要求"新数据行数 > 现有行数"。
DENSE_TABLES = {"daily_kline", "daily_basic", "adj_factor", "moneyflow"}

FETCHERS = {
    "daily_kline": lambda f, d: f.fetch_daily_kline(d),
    "daily_basic": lambda f, d: f.fetch_daily_basic(d),
    "adj_factor": lambda f, d: f.fetch_adj_factor(d),
    "stk_limit": lambda f, d: f.fetch_stk_limit(d),
    "stock_st": lambda f, d: f.fetch_stock_st(d),
    "suspend_d": lambda f, d: f.fetch_suspend_d(d),
    # t118 空响应形态 (磁盘 0 行但上游有数) 也走同一修复工具
    "block_trade": lambda f, d: f.fetch_block_trade(d),
    "moneyflow": lambda f, d: f.fetch_moneyflow(d) if hasattr(f, "fetch_moneyflow")
    else f._pro.moneyflow(trade_date=d),
}

COL = {
    "daily_kline": "trade_date",
    "daily_basic": "trade_date",
    "adj_factor": "trade_date",
    "stk_limit": "trade_date",
    "stock_st": "trade_date",
    "suspend_d": "trade_date",
    "block_trade": "trade_date",
    "moneyflow": "trade_date",
}


def partitions(table_dir: Path) -> list[str]:
    return sorted(p.name.split("=", 1)[1] for p in table_dir.glob("date=*"))


def codes_of(fp: Path) -> tuple[int, int]:
    t = pq.read_table(fp, columns=["ts_code"])
    col = t.column("ts_code").to_pylist()
    return len(col), len({c for c in col if c})


def repair(table: str, dates: list[str], data_dir: Path, fetcher, dry_run: bool) -> int:
    tdir = data_dir / "stock" / table
    if not tdir.exists():
        logger.error(f"{table}: 目录不存在 {tdir}")
        return 1
    existing = partitions(tdir)
    bad = 0
    for d in dates:
        fp = tdir / f"date={d}" / "data.parquet"
        cur_rows, cur_codes = codes_of(fp) if fp.exists() else (0, 0)
        prior = [x for x in existing if x < d]
        ref_rows = ref_codes = 0
        if prior:
            rfp = tdir / f"date={prior[-1]}" / "data.parquet"
            try:
                ref_rows, ref_codes = codes_of(rfp)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"{table} {d}: 参照分区 {prior[-1]} 读不出 ({e})")
        df = FETCHERS[table](fetcher, d)
        new_rows = 0 if df is None else len(df)
        new_codes = 0 if df is None or "ts_code" not in df.columns else df["ts_code"].nunique()
        cov = None
        if table in DENSE_TABLES and ref_codes >= MIN_REF_ROWS:
            cov = new_codes / ref_codes
        ok = new_rows > 0 and (cov is None or cov >= MIN_COVERAGE)
        logger.info(
            f"{table} {d}: 磁盘 {cur_rows}/{cur_codes}, 新取 {new_rows}/{new_codes}, "
            f"参照 {prior[-1] if prior else '-'} {ref_rows}/{ref_codes}, "
            f"coverage={'n/a' if cov is None else f'{cov:.3f}'} -> "
            f"{'ACCEPT' if ok else 'REJECT'}"
        )
        if not ok:
            bad += 1
            continue
        if new_rows <= cur_rows:
            logger.info(f"{table} {d}: 新数据行数 {new_rows} 不大于现有 {cur_rows}, 无需覆盖")
            continue
        if dry_run:
            logger.info(f"{table} {d}: [dry-run] 将覆盖写 {cur_rows} -> {new_rows} 行")
            continue
        store = DailyPartitionStore(tdir, strict_dates=True)
        df = coerce_date_dtypes(df)
        part = tdir / f"date={d}"
        part.mkdir(parents=True, exist_ok=True)
        if fp.exists():
            bak = part / f"data.parquet.bak-{dt.datetime.now():%Y%m%d%H%M%S}"
            shutil.move(str(fp), str(bak))
            logger.info(f"{table} {d}: 旧分区备份 -> {bak.name}")
        tmp = part / "data.parquet.tmp"
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), tmp)
        os.replace(tmp, fp)
        _, after_codes = codes_of(fp)
        logger.info(f"{table} {d}: 已覆盖 {cur_rows} -> {new_rows} 行 ({after_codes} 只)")
    return bad


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", action="append", required=True,
                    help="表名, 可重复: --table adj_factor --table daily_kline")
    ap.add_argument("--dates", action="append", required=True,
                    help="日期列表 (逗号分隔), 与 --table 按出现顺序一一对应")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--config", default="config/settings.toml")
    args = ap.parse_args()

    if len(args.table) != len(args.dates):
        ap.error("--table 与 --dates 必须成对出现, 数量一致")

    cfg = load_config(Path(args.config))
    fetcher = TushareFetcher(cfg.tushare_token, cfg.tushare_http_url)
    bad = 0
    for table, dates in zip(args.table, args.dates):
        dl = [d.strip() for d in dates.split(",") if d.strip()]
        bad += repair(table, dl, Path(cfg.data_dir), fetcher, args.dry_run)
    logger.info(f"完成: 拒绝 {bad} 项")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())