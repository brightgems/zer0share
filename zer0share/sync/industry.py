from loguru import logger
from zer0share.storage import SnapshotStore, DailyPartitionStore
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import (SnapshotSyncJob, SyncJob, advance_frontier,
                                  reconcile_cursor, plan_auto_window,
                                  MAX_AUTO_DAYS_PER_RUN, MAX_CONSECUTIVE_FAILURES)
from zer0share.catalog import SW_CLASSIFY_SPEC, SW_MEMBER_SPEC, SW_DAILY_SPEC, CI_MEMBER_SPEC
import zer0share.dateutil as dateutil
import pandas as pd
import time

# SW2021 L1 industry codes (31 industries)
SW_L1_CODES = [
    '801010.SI', '801030.SI', '801040.SI', '801050.SI', '801080.SI', '801880.SI',
    '801110.SI', '801120.SI', '801130.SI', '801140.SI', '801150.SI', '801160.SI',
    '801170.SI', '801180.SI', '801200.SI', '801210.SI', '801780.SI', '801790.SI',
    '801230.SI', '801710.SI', '801720.SI', '801730.SI', '801890.SI', '801740.SI',
    '801750.SI', '801760.SI', '801770.SI', '801950.SI', '801960.SI', '801970.SI',
    '801980.SI',
]


class IndustrySyncJob(SyncJob):
    table_name = "industry"
    supports_date_range = False

    def __init__(self, fetch_classify, fetch_member, store_classify: SnapshotStore, store_member: SnapshotStore):
        self._fetch_classify = fetch_classify
        self._fetch_member = fetch_member
        self._store_classify = store_classify
        self._store_member = store_member

    def run(self, rt: SyncRuntime, start_date=None, end_date=None) -> None:
        if rt.calendar.skip_if_not_trading("SSE"):
            return
        today = rt.calendar.today()
        try:
            df_classify = self._fetch_classify()
            self._store_classify.write(df_classify)
            rt.meta.update_last_date("sw_classify", today)
            logger.info(f"sw_classify 同步完成: {len(df_classify)} 条")

            df_member = self._fetch_member()
            self._store_member.write(df_member)
            rt.meta.update_last_date("sw_member", today)
            logger.info(f"sw_member 同步完成: {len(df_member)} 条")

            rt.notifier.send_success(
                f"industry 同步完成\n"
                f"日期：{today}｜分类 {len(df_classify)} 条｜成分 {len(df_member)} 条"
            )
        except Exception as e:
            logger.error(f"industry 同步失败: {e}")
            rt.notifier.send(f"industry 同步失败\n{e}")
            raise


class SwDailySyncJob(SyncJob):
    table_name = "sw_daily"
    supports_date_range = True

    def __init__(self, fetch, store: DailyPartitionStore):
        self._fetch = fetch
        self._store = store

    def run(self, rt: SyncRuntime, start_date=None, end_date=None) -> None:
        today = rt.calendar.today()
        last = rt.meta.get_last_date("sw_daily")
        auto = start_date is None
        if auto:
            # 起跑前校正游标 (与 DailySyncJob 同口径, 见 _jobs.reconcile_cursor):
            # 游标越过磁盘 max 时必须回退到磁盘真值, 否则 start=last+1 会让
            # 那些没落盘的日子永远不进待补清单。
            last = reconcile_cursor(self._store, last)
            start = dateutil.add_days(last, 1) if last else SW_DAILY_SPEC.first_date
            end = today
            if start > end:
                logger.info("sw_daily 已是最新，无需同步")
                return
        else:
            start = start_date
            end = end_date or today
            if start > end:
                raise ValueError("start_date must be on or before end_date")

        # Get all trading days in the date range
        trading_days = rt.calendar.get_trading_days("SSE", start, end)
        if not trading_days:
            logger.info(f"sw_daily {start} ~ {end} 无交易日")
            return

        trading_days = plan_auto_window(trading_days, auto=auto,
                                        budget=MAX_AUTO_DAYS_PER_RUN)
        logger.info(f"sw_daily 同步开始: {start} ~ {end}, {len(trading_days)} 个交易日")

        success = skipped_existing = total_rows = 0
        first_written = last_written = None
        failed_days = []
        consec_fail = 0
        aborted = False

        for trade_date in trading_days:
            if self._store.exists(trade_date):
                skipped_existing += 1
                continue

            try:
                # Fetch all industries for this date at once
                df = self._fetch(ts_code=None, start_date=trade_date, end_date=trade_date)
                time.sleep(0.3)

                if df.empty:
                    logger.warning(f"sw_daily {trade_date} 无数据")
                    failed_days.append(trade_date)
                    consec_fail += 1
                    if consec_fail >= MAX_CONSECUTIVE_FAILURES:
                        logger.error(
                            f"sw_daily: 连续 {consec_fail} 天无数据, 本轮提前中止 "
                            f"(停在 {trade_date}) —— 上游大概率整体不可用, 下轮从游标续"
                        )
                        trading_days = trading_days[:trading_days.index(trade_date) + 1]
                        aborted = True
                        break
                    continue

                self._store.write(trade_date, df.reset_index(drop=True))
                total_rows += len(df)
                if first_written is None:
                    first_written = trade_date
                last_written = trade_date
                success += 1
                consec_fail = 0

                if success % 10 == 0:
                    logger.info(f"sw_daily 进度: {success}/{len(trading_days)} 天")

            except Exception as e:
                logger.error(f"sw_daily {trade_date} 拉取失败: {e}")
                failed_days.append(trade_date)
                consec_fail += 1
                if consec_fail >= MAX_CONSECUTIVE_FAILURES:
                    logger.error(
                        f"sw_daily: 连续 {consec_fail} 天拉取失败, 本轮提前中止 "
                        f"(停在 {trade_date}), 下轮从游标续"
                    )
                    trading_days = trading_days[:trading_days.index(trade_date) + 1]
                    aborted = True
                    break

        # 游标只跨过磁盘上真有的分区 (advance_frontier, 与 DailySyncJob 同口径)。
        # 旧实现逐日 update_last_date(trade_date) 会在"这天取数失败/无数据"时仍把
        # 游标推过去 —— 下轮 start=last+1 再也不回头补, 攒出静默空洞。实测
        # 2026-11-03: sw_daily 覆盖区间内 1618 个交易日无分区。
        # 自动模式允许回退 (修历史坏状态); 显式 --start-date 回补不得拖回在用游标。
        frontier = advance_frontier(self._store, last, trading_days,
                                    allow_rewind=auto)
        if frontier is not None and frontier != last:
            rt.meta.update_last_date("sw_daily", frontier)

        date_range = (
            f"{first_written} ~ {last_written}" if success > 1
            else (first_written or end)
        )
        msg = (
            f"sw_daily 同步完成\n"
            f"日期：{date_range}\n"
            f"写入 {success} 天 / {total_rows} 条记录｜已存在 {skipped_existing}"
        )
        if failed_days:
            msg += f"\n失败天数: {len(failed_days)}"
        logger.info(msg)
        if failed_days:
            rt.notifier.send(msg)
        else:
            rt.notifier.send_success(msg)


def build_jobs(cfg, fetcher) -> list[SyncJob]:
    d = cfg.data_dir
    return [
        IndustrySyncJob(
            fetch_classify=fetcher.fetch_sw_classify,
            fetch_member=lambda: fetcher.fetch_sw_member(
                draft_path=d / "stock" / "industry" / "sw_member" / "data.parquet.draft"),
            store_classify=SnapshotStore(d / "stock" / "industry" / "sw_classify" / "data.parquet"),
            store_member=SnapshotStore(d / "stock" / "industry" / "sw_member" / "data.parquet"),
        ),
        SwDailySyncJob(
            fetch=fetcher.fetch_sw_daily,
            store=DailyPartitionStore(d / "stock" / "industry" / "sw_daily"),
        ),
        SnapshotSyncJob(
            table_name=CI_MEMBER_SPEC.name,
            spec=CI_MEMBER_SPEC,
            fetch=lambda: fetcher.fetch_ci_member(
                draft_path=d / "stock" / "industry" / "ci_member" / "data.parquet.draft"),
            store=SnapshotStore(d / "stock" / "industry" / "ci_member" / "data.parquet"),
        ),
    ]
