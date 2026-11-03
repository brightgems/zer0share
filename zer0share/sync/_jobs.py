"""
sync/_jobs.py — Abstract and concrete sync job implementations.

SyncJob          ABC with table_name, supports_date_range, abstract run()
DailySyncJob     Daily-partitioned table sync (loops over trading days)
SnapshotSyncJob  Single-file snapshot table sync
"""
import time
import datetime as dt
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Callable

import pandas as pd
from loguru import logger

import zer0share.dateutil as dateutil
from zer0share.query.repository import DailyTableSpec, TableSpec
from zer0share.storage import DailyPartitionStore, SnapshotStore
from zer0share.sync import SyncRuntime

PROGRESS_INTERVAL = 50
_RETRY_DELAYS = (5, 15, 45)  # seconds between retries


def advance_frontier(store, cur: str | None, dates: list[str],
                     *, allow_rewind: bool = True) -> str | None:
    """沿 dates 顺序推进游标, 但**只跨过磁盘上确实有分区的日子**。

    动机 (2026-11-03 实测, 全表审计): 原实现无条件 `update_last_date(max(days))`,
    而 `end` 或 `max(trading_days)` 往往包含**取数失败/上游尚未出数**的日子 —— 那
    些日子没有落盘分区, 游标却越过它们, 下次 sync 的 `start = last + 1` 便再也不会
    回头补。结果是"零报错 + 永久空洞": 27 张表的游标都比磁盘 max 新 (daily_kline
    游标 20261102 / 磁盘只到 20261030, daily_basic 同, fund_daily/fut_daily 同),
    hk_hold 更创下单表 6 个交易日空洞。上游实测都有数 (daily 20261102 返 5571 行,
    fund_daily 2187 行, top_list 78 行) —— 纯本地丢了。

    游标语义必须是"已连续覆盖到哪一天", 不是"请求到哪一天"。遇到第一个缺分区
    的日子就停, 下轮 sync 从那天重来。

    回退分支 (allow_rewind=True, 即自动模式): 存量数据里游标已经**越过**磁盘 max
    (那正是本缺陷留下的坏状态), 只向前走永远修不回来 —— 先把游标拉回磁盘 max, 再
    沿 dates 向前推进。
    allow_rewind=False (显式 --start-date 回补历史区间): 只许前进, 不许把在用游标
    往回拖 —— 回补 2020 年不该让生产游标退回 2020 (回归 test_..._does_not_rewind_meta)。

    返回新的 frontier (可能等于 cur, 自动模式下也可能比 cur 小)。
    """
    if store is None:
        return cur

    f = cur
    # 拉回: 游标 > 磁盘 max 说明它越过了没落盘的日子, 必须回退到磁盘真值。
    if allow_rewind:
        disk_max = _max_partition_date(store)
        if f is not None and disk_max is not None and f > disk_max:
            f = disk_max

    for d in sorted(dates):
        if not store.exists(d):
            break
        if f is None or d > f:
            f = d
    return f


def _max_partition_date(store) -> str | None:
    """磁盘上最大的 date= 分区名 (无分区 -> None)。"""
    try:
        parts = [p.name.split("=", 1)[1]
                 for p in Path(store._dir).glob("date=*")
                 if "=" in p.name]
    except Exception:  # noqa: BLE001 — 目录不存在/无权限一律当无分区
        return None
    return max(parts) if parts else None


def reconcile_cursor(store, cursor: str | None) -> str | None:
    """起跑前校正游标: 游标**越过**磁盘 max 时必须回退到磁盘真值。

    放在 run() 起点而不是只放在收尾, 因为下轮 `start = last + 1` 完全依赖游标 ——
    游标在 20261102 而磁盘停在 20261030 时, start=20261103, 那些空洞日子永远不进
    待补清单, 收尾的 advance_frontier 也救不回来 (它只在被请求的日期范围内工作)。
    """
    if store is None or cursor is None:
        return cursor
    disk_max = _max_partition_date(store)
    if disk_max is not None and cursor > disk_max:
        logger.warning(
            f"游标 {cursor} 越过磁盘 max {disk_max} (历史空洞), 回退游标重补"
        )
        return disk_max
    return cursor


def _format_duration(seconds: float) -> str:
    total_seconds = max(0, int(seconds))
    hours, remainder = divmod(total_seconds, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def _estimate_eta(elapsed_seconds: float, processed: int, total: int) -> str:
    if processed <= 0 or total <= processed:
        return "00:00:00"
    seconds_per_item = elapsed_seconds / processed
    remaining = total - processed
    return _format_duration(seconds_per_item * remaining)


def _date_range_days(start: str, end: str) -> list[str]:
    start_date = dateutil.parse_date(start)
    end_date = dateutil.parse_date(end)
    days = []
    current = start_date
    while current <= end_date:
        days.append(current.strftime("%Y%m%d"))
        current += dt.timedelta(days=1)
    return days


class SyncJob(ABC):
    table_name: str
    supports_date_range: bool

    @abstractmethod
    def run(self, rt: SyncRuntime, start_date: str | None = None, end_date: str | None = None) -> None:
        ...


class DailySyncJob(SyncJob):
    def __init__(
        self,
        table_name: str,
        spec: DailyTableSpec,
        fetch: Callable[[str], pd.DataFrame],
        store: DailyPartitionStore,
        write_empty: bool = False,
        exchange: str = "SSE",
        supports_date_range: bool = True,
        period: str = "day",
    ):
        self.table_name = table_name
        self.spec = spec
        self.fetch = fetch
        self.store = store
        self.write_empty = write_empty
        self.exchange = exchange
        self.supports_date_range = supports_date_range
        self.period = period

    def run(
        self,
        rt: SyncRuntime,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> None:
        today = rt.calendar.today()

        if start_date is None:
            last = rt.meta.get_last_date(self.spec.name)
            last = reconcile_cursor(self.store, last)
            start = dateutil.add_days(last, 1) if last is not None else self.spec.first_date
            end = today
            if start > end:
                logger.info(f"{self.spec.name}: 已是最新 (last={last})")
                return
        else:
            start = start_date
            end = end_date if end_date is not None else today
            if start > end:
                raise ValueError(
                    f"start_date {start} is after end_date {end}"
                )

        trade_cal_loaded = rt.meta.get_last_date("trade_cal") is not None
        if self.period == "week":
            trading_days = rt.calendar.get_week_end_trading_days(self.exchange, start, end)
        elif self.period == "month":
            trading_days = rt.calendar.get_month_end_trading_days(self.exchange, start, end)
        else:
            trading_days = rt.calendar.get_trading_days(self.exchange, start, end)

        if not trading_days:
            if not trade_cal_loaded:
                raise RuntimeError(
                    f"No trading days found for {self.exchange} between {start} and {end}. "
                    "Trade calendar may not be loaded. Run `sync --table trade_cal` first."
                )
            return

        logger.info(
            f"{self.spec.name}: start {start} ~ {end}, "
            f"trading_days={len(trading_days)}"
        )

        success = 0
        total_rows = 0
        empty = 0
        skipped_existing = 0
        current_meta = rt.meta.get_last_date(self.spec.name)
        started_at = time.monotonic()

        for i, trade_date in enumerate(trading_days):
            if self.store.exists(trade_date):
                skipped_existing += 1
                continue

            last_exc: Exception | None = None
            for attempt, delay in enumerate((*_RETRY_DELAYS, None), start=1):
                try:
                    df = self.fetch(trade_date)
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    if delay is None:
                        break
                    logger.warning(
                        f"{self.spec.name}: fetch failed on {trade_date} "
                        f"(attempt {attempt}), retry in {delay}s: {exc}"
                    )
                    time.sleep(delay)
            if last_exc is not None:
                logger.error(f"{self.spec.name}: fetch failed on {trade_date} after {attempt} attempts: {last_exc}")
                rt.notifier.send(
                    f"{self.spec.name} 同步失败\n"
                    f"日期：{trade_date}｜{last_exc}"
                )
                raise last_exc

            time.sleep(0.2)

            if df is not None and not df.empty:
                self.store.write(trade_date, df)
                success += 1
                total_rows += len(df)
            elif self.write_empty:
                self.store.write(trade_date, df if df is not None else pd.DataFrame())
                empty += 1
            else:
                empty += 1

            if (i + 1) % PROGRESS_INTERVAL == 0:
                processed = i + 1
                total = len(trading_days)
                elapsed = time.monotonic() - started_at
                percent = processed / total * 100 if total else 100.0
                logger.info(
                    f"{self.spec.name}: progress {processed}/{total} ({percent:.1f}%) "
                    f"success={success} empty={empty} skipped={skipped_existing} "
                    f"elapsed={_format_duration(elapsed)} "
                    f"eta={_estimate_eta(elapsed, processed, total)}"
                )

        # 游标只跨过磁盘上真有的分区 (见 advance_frontier): 取数失败/上游未出数的
        # 日子必须把游标卡住, 否则下轮 start=last+1 永久跳过 -> 静默空洞。
        # allow_rewind 只在自动模式开: 显式 --start-date 回补历史不得把在用游标拖回去。
        frontier = advance_frontier(self.store, current_meta, trading_days,
                                    allow_rewind=start_date is None)
        if frontier is not None and frontier != current_meta:
            rt.meta.update_last_date(self.spec.name, frontier)
            current_meta = frontier

        total = len(trading_days)
        elapsed = time.monotonic() - started_at
        logger.info(
            f"{self.spec.name}: done total={total} "
            f"success={success} empty={empty} skipped={skipped_existing} "
            f"elapsed={_format_duration(elapsed)}"
        )
        date_range = (
            f"{trading_days[0]} ~ {trading_days[-1]}" if len(trading_days) > 1
            else trading_days[0]
        )
        uncovered = [d for d in trading_days
                     if frontier is None or d > frontier]
        tail = ""
        if uncovered:
            tail = (f"\n⚠️ 未落盘 {len(uncovered)} 天 (游标停在 {frontier}): "
                    f"{uncovered[0]} ~ {uncovered[-1]}｜下轮续补")
        rt.notifier.send(
            f"{self.spec.name} 同步完成\n"
            f"日期：{date_range}\n"
            f"写入 {success} 天 / {total_rows} 条记录｜空 {empty}｜已存在 {skipped_existing}｜耗时 {_format_duration(elapsed)}"
            f"{tail}"
        )


class CalendarDateSyncJob(SyncJob):
    def __init__(
        self,
        table_name: str,
        spec: DailyTableSpec,
        fetch: Callable[[str], pd.DataFrame],
        store: DailyPartitionStore,
        write_empty: bool = True,
        supports_date_range: bool = True,
    ):
        self.table_name = table_name
        self.spec = spec
        self.fetch = fetch
        self.store = store
        self.write_empty = write_empty
        self.supports_date_range = supports_date_range

    def run(
        self,
        rt: SyncRuntime,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> None:
        today = rt.calendar.today()
        last = rt.meta.get_last_date(self.spec.name)

        if start_date is None:
            last = reconcile_cursor(self.store, last)
            start = dateutil.add_days(last, 1) if last is not None else self.spec.first_date
            end = today
            if start > end:
                logger.info(f"{self.spec.name}: 已是最新 (last={last})")
                return
        else:
            start = start_date
            end = end_date if end_date is not None else today
            if start > end:
                raise ValueError(f"start_date {start} is after end_date {end}")

        days = _date_range_days(start, end)
        logger.info(f"{self.spec.name}: start {start} ~ {end}, days={len(days)}")

        success = 0
        total_rows = 0
        empty = 0
        skipped_existing = 0
        current_meta = last
        started_at = time.monotonic()

        for i, ann_date in enumerate(days):
            if self.store.exists(ann_date):
                skipped_existing += 1
                continue

            last_exc: Exception | None = None
            for attempt, delay in enumerate((*_RETRY_DELAYS, None), start=1):
                try:
                    df = self.fetch(ann_date)
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    if delay is None:
                        break
                    logger.warning(
                        f"{self.spec.name}: fetch failed on {ann_date} "
                        f"(attempt {attempt}), retry in {delay}s: {exc}"
                    )
                    time.sleep(delay)
            if last_exc is not None:
                logger.error(f"{self.spec.name}: fetch failed on {ann_date} after {attempt} attempts: {last_exc}")
                rt.notifier.send(
                    f"{self.spec.name} 同步失败\n"
                    f"日期：{ann_date}｜{last_exc}"
                )
                raise last_exc

            time.sleep(0.2)

            if df is not None and not df.empty:
                self.store.write(ann_date, df)
                success += 1
                total_rows += len(df)
            elif self.write_empty:
                self.store.write(ann_date, df if df is not None else pd.DataFrame())
                empty += 1
            else:
                empty += 1

            if (i + 1) % PROGRESS_INTERVAL == 0:
                processed = i + 1
                elapsed = time.monotonic() - started_at
                percent = processed / len(days) * 100 if days else 100.0
                logger.info(
                    f"{self.spec.name}: progress {processed}/{len(days)} ({percent:.1f}%) "
                    f"success={success} empty={empty} skipped={skipped_existing} "
                    f"elapsed={_format_duration(elapsed)} "
                    f"eta={_estimate_eta(elapsed, processed, len(days))}"
                )

        # 同 DailySyncJob: 游标只跨过真落盘的日子 (见 advance_frontier)。
        frontier = advance_frontier(self.store, current_meta, days,
                                    allow_rewind=start_date is None)
        if frontier is not None and frontier != current_meta:
            rt.meta.update_last_date(self.spec.name, frontier)
            current_meta = frontier

        elapsed = time.monotonic() - started_at
        logger.info(
            f"{self.spec.name}: done total={len(days)} "
            f"success={success} empty={empty} skipped={skipped_existing} "
            f"elapsed={_format_duration(elapsed)}"
        )
        date_range = (
            f"{days[0]} ~ {days[-1]}" if len(days) > 1
            else days[0]
        )
        rt.notifier.send(
            f"{self.spec.name} 同步完成\n"
            f"日期：{date_range}\n"
            f"写入 {success} 天 / {total_rows} 条记录｜空 {empty}｜已存在 {skipped_existing}｜耗时 {_format_duration(elapsed)}"
        )


class SnapshotSyncJob(SyncJob):
    def __init__(
        self,
        table_name: str,
        spec: TableSpec,
        fetch: Callable[[], pd.DataFrame],
        store: SnapshotStore,
        skip_non_trading: bool = True,
        exchange: str = "SSE",
        supports_date_range: bool = False,
    ):
        self.table_name = table_name
        self.spec = spec
        self.fetch = fetch
        self.store = store
        self.skip_non_trading = skip_non_trading
        self.exchange = exchange
        self.supports_date_range = supports_date_range

    def run(
        self,
        rt: SyncRuntime,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> None:
        if self.skip_non_trading and rt.calendar.skip_if_not_trading(self.exchange):
            return

        today = rt.calendar.today()

        try:
            df = self.fetch()
        except Exception as exc:
            logger.error(f"{self.spec.name}: fetch failed: {exc}")
            rt.notifier.send(f"{self.spec.name} 同步失败\n{exc}")
            raise

        self.store.write(df)
        rt.meta.update_last_date(self.spec.name, today)
        logger.info(f"{self.spec.name}: snapshot written ({len(df)} rows)")
        rt.notifier.send(
            f"{self.spec.name} 同步完成\n"
            f"日期：{today}｜{len(df)} 行"
        )
