import time
from pathlib import Path

import pandas as pd
from loguru import logger

from zer0share.sources.tushare import OPTIONS_EXCHANGES
from zer0share.storage import DailyPartitionStore, SnapshotStore
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import DailySyncJob, SyncJob
from zer0share.catalog import OPT_BASIC_SPEC, OPT_DAILY_SPEC


class OptBasicSyncJob(SyncJob):
    """期权合约快照。主端点 opt_basic 池配额极低 (2026-11-20 实测单发间歇
    30-70s 一拒), 单交易所都可能一轮啃不完列×页; 按 exchange 键断点稿,
    啃完一个存一个, 全量凑齐前 job 红着、下轮续跑。"""
    table_name = "opt_basic"
    supports_date_range = False

    def __init__(self, fetch, store: SnapshotStore, draft_path):
        self._fetch = fetch
        self._store = store
        self._draft_path = Path(draft_path)

    def run(self, rt: SyncRuntime, start_date=None, end_date=None) -> None:
        from zer0share.fetcher import _MemberDraft
        today = rt.calendar.today()
        # 当日已取全 -> 直接返回 (2026-11-21): 快照表一轮日内重跑不该再烧一轮
        # 6 交易所 × 数页的池额度 (opt_basic 单发 12,000 行, 全量 221,063 条)。
        last = rt.meta.get_last_date(self.table_name)
        if last is not None and str(last).replace("-", "") >= str(today).replace("-", ""):
            logger.info(f"opt_basic 今日已同步 (last_date={last}), 跳过")
            return
        draft = _MemberDraft(self._draft_path, key_cols=("exchange",))
        expected = {(e,) for e in OPTIONS_EXCHANGES}
        draft.prune(expected)
        try:
            for exchange in OPTIONS_EXCHANGES:
                if (exchange,) in draft.done:
                    continue
                logger.info(f"opt_basic 拉取 {exchange} (断点稿已 {len(draft.done)}/{len(expected)})")
                df = self._fetch(exchange)
                time.sleep(0.2)
                if not df.empty:
                    draft.add(df)
            missing = expected - draft.done
            if missing:
                raise RuntimeError(f"opt_basic 断点稿缺交易所 {sorted(missing)}, 下一轮续跑")
            combined = draft.frame()
            self._store.write(combined)
            rt.meta.update_last_date("opt_basic", today)
            logger.info(f"opt_basic 同步完成: {len(combined)} 条")
            rt.notifier.send_success(f"opt_basic 同步完成\n日期：{today}｜{len(combined)} 条记录")
            draft.clear()
        except Exception as e:
            draft.save()
            logger.error(f"opt_basic 同步失败: {e}")
            rt.notifier.send(f"opt_basic 同步失败\n{e}")
            raise


def build_jobs(cfg, fetcher) -> list[SyncJob]:
    od = cfg.data_dir / "options"
    return [
        OptBasicSyncJob(
            fetch=fetcher.fetch_opt_basic,
            store=SnapshotStore(od / "opt_basic" / "data.parquet"),
            draft_path=od / "opt_basic" / "data.parquet.draft",
        ),
        DailySyncJob(
            table_name=OPT_DAILY_SPEC.name, spec=OPT_DAILY_SPEC,
            fetch=fetcher.fetch_opt_daily, store=DailyPartitionStore(od / "opt_daily"),
        ),
    ]
