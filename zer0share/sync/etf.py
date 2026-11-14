from types import SimpleNamespace

from zer0share.catalog import (
    ETF_BASIC_SPEC,
    ETF_INDEX_SPEC,
    ETF_SHARE_SIZE_SPEC,
    ETF_SH_CONS_SPEC,
    FUND_DAILY_SPEC,
)
from zer0share.storage import DailyPartitionStore, SnapshotStore
from zer0share.sync._jobs import DailySyncJob, SnapshotSyncJob, SyncJob

try:
    from zer0share.catalog import FUND_ADJ_SPEC
except ImportError:  # pragma: no cover - fallback until catalog wiring lands
    FUND_ADJ_SPEC = SimpleNamespace(name="fund_adj", first_date="20100101")


def build_jobs(cfg, fetcher) -> list[SyncJob]:
    etf_dir = cfg.data_dir / "etf"
    return [
        DailySyncJob(
            table_name=FUND_DAILY_SPEC.name,
            spec=FUND_DAILY_SPEC,
            fetch=fetcher.fetch_fund_daily,
            store=DailyPartitionStore(etf_dir / "fund_daily"),
        ),
        DailySyncJob(
            table_name=FUND_ADJ_SPEC.name,
            spec=FUND_ADJ_SPEC,
            fetch=fetcher.fetch_fund_adj,
            store=DailyPartitionStore(etf_dir / "fund_adj"),
        ),
        DailySyncJob(
            table_name=ETF_SHARE_SIZE_SPEC.name,
            spec=ETF_SHARE_SIZE_SPEC,
            fetch=fetcher.fetch_etf_share_size,
            store=DailyPartitionStore(etf_dir / "etf_share_size"),
            # 稀疏表 (2010 年只有 19~21 只 ETF, 且个别交易日上游确实是 0 行):
            # write_empty=False 时, 一个真·无数据的交易日会让游标永久卡死 ——
            # advance_frontier 遇到第一个缺分区就 break, 而自动模式窗口又以游标
            # 为起点 (cursor+250 天), 于是每轮只重扫 2010 那 250 天、全部 skip,
            # 日志只留一行 INFO `success=0 empty=1 skipped=249`, 零报错。
            # 实测 2026-11-14: 游标卡在 20101029, 20101101 上游恒返 0 行 (3/3),
            # 磁盘 max=20261102 之后一格没进 —— 停更 8 个交易日。
            # write_empty=True 走空响应探针: 连 EMPTY_CONFIRM_ROUNDS 轮都空才写
            # 空分区放行游标 (与 stock_st/suspend_d/share_float/block_trade 同款)。
            write_empty=True,
        ),
        # t188 (2026-11-15 乔治「同意」采纳林克建议，落地为方案 b — 摘除同步目标；
        # 原报告建议 c 只降级日志，此处比 c 更彻底，理由见下):
        # 上游 offset 分页已死 — offset>0 与
        # limit>3000 全部 pool_exhausted (实测 6/6 vs 0/3), 而该表日均 ~99.5k 行
        # = 33 页全靠 offset 推进 → 页1 满 3000 即整日 raise, 每晚一条 ERROR,
        # 且本仓因子研究零消费方 (grep scripts/ loop_v2/ 仅 t102 回补脚本自身)。
        # 从同步目标摘除, 磁盘 252 分区快照保留不删。
        # 恢复方法: 取消注释下面的 job (上游分页能力修复后)。
        # DailySyncJob(
        #     table_name=ETF_SH_CONS_SPEC.name,
        #     spec=ETF_SH_CONS_SPEC,
        #     fetch=fetcher.fetch_etf_sh_cons,
        #     store=DailyPartitionStore(etf_dir / "etf_sh_cons"),
        # ),
        SnapshotSyncJob(
            table_name=ETF_BASIC_SPEC.name,
            spec=ETF_BASIC_SPEC,
            fetch=fetcher.fetch_etf_basic,
            store=SnapshotStore(etf_dir / "etf_basic" / "data.parquet"),
            skip_non_trading=False,
        ),
        SnapshotSyncJob(
            table_name=ETF_INDEX_SPEC.name,
            spec=ETF_INDEX_SPEC,
            fetch=fetcher.fetch_etf_index,
            store=SnapshotStore(etf_dir / "etf_index" / "data.parquet"),
            skip_non_trading=False,
        ),
    ]
