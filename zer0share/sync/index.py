import datetime as dt
import time
from pathlib import Path

import pandas as pd
from loguru import logger

import zer0share.dateutil as dateutil
from zer0share.catalog import IDX_ANNS_SPEC, INDEX_DAILY_SPEC, INDEX_WEIGHT_SPEC
from zer0share.sources.tushare import INDEX_DAILY_CODES
from zer0share.storage import DailyPartitionStore, IndexWeightStore
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import CalendarDateSyncJob, SyncJob
from zer0share.sync._jobs import _RETRY_DELAYS

# 000300.SH: t237 MFE 正式口径需要沪深300历史成分权重 (2012起, tushare index_weight)。
INDEX_CODES = ["000300.SH", "399300.SZ", "000905.SH", "000852.SH"]


def _chunk_range(start: str, end: str, *, years: int = 3) -> list[tuple[str, str]]:
    """把 [start, end] 切成不超 `years` 年的连续子窗口 (闭区间, 无空隙)。

    上游 index_daily 对超长区间返回 `[date_range_too_large] 历史区间超过单次
    安全范围，请按日期分段` (实测 19901219~2026xxxx 必失败)。分段后每个窗口
    都落在安全区, 且子窗口首尾相接 -> 不会漏日。
    """
    def _p(s: str) -> dt.date:
        return dt.date(int(s[:4]), int(s[4:6]), int(s[6:8]))

    def _f(d: dt.date) -> str:
        return d.strftime("%Y%m%d")

    lo, hi = _p(start), _p(end)
    out: list[tuple[str, str]] = []
    cur = lo
    while cur <= hi:
        try:
            nxt_end = cur.replace(year=cur.year + years) - dt.timedelta(days=1)
        except ValueError:            # 2/29
            nxt_end = cur.replace(year=cur.year + years, day=28) - dt.timedelta(days=1)
        if nxt_end >= hi:
            out.append((_f(cur), _f(hi)))
            break
        out.append((_f(cur), _f(nxt_end)))
        cur = nxt_end + dt.timedelta(days=1)
    return out or [(start, end)]


def _index_weight_meta_key(index_code: str) -> str:
    return f"index_weight:{index_code}"


class IndexWeightSyncJob(SyncJob):
    table_name = "index_weight"
    supports_date_range = True

    def __init__(self, fetch, store: IndexWeightStore):
        self._fetch = fetch
        self._store = store

    def run(self, rt: SyncRuntime, start_date=None, end_date=None) -> None:
        today = rt.calendar.today()
        end = end_date or today
        if start_date is not None and start_date > end:
            raise ValueError("start_date must be on or before end_date")

        success = empty_months = skipped_existing = requests = 0
        coverage_dates = []
        failures: list[str] = []

        for index_code in INDEX_CODES:
            meta_key = _index_weight_meta_key(index_code)
            last = rt.meta.get_last_date(meta_key)
            start = start_date or (dateutil.add_days(last, 1) if last else INDEX_WEIGHT_SPEC.first_date)
            if start > end:
                logger.info(f"index_weight {index_code} 已覆盖到 {last}，无需同步")
                if last is not None:
                    coverage_dates.append(last)
                continue

            ranges = dateutil.month_ranges(start, end)
            logger.info(f"index_weight {index_code} 同步开始: {start} ~ {end}, 共 {len(ranges)} 个月度窗口")
            try:
                for processed, (month_start, month_end) in enumerate(ranges, start=1):
                    # 重试 (2026-11-06): 同文件 IndexDailySyncJob 早就有 _RETRY_DELAYS,
                    # 本 job 漏了 —— 单个窗口遇到 upstream_pool_exhausted 就整表 raise,
                    # 后面所有指数代码 (以及它们本来能推进的游标) 全部丢。
                    # 实测 2026-11-06 12:15 000905.SH 第 131 个窗口一次抖动即整表失败。
                    last_exc: Exception | None = None
                    df = None
                    for attempt, delay in enumerate((*_RETRY_DELAYS, None), start=1):
                        try:
                            df = self._fetch(index_code, month_start, month_end)
                            last_exc = None
                            break
                        except Exception as exc:  # noqa: BLE001 — 由外层统一 raise
                            last_exc = exc
                            if delay is None:
                                break
                            logger.warning(
                                f"index_weight {index_code} {month_start}~{month_end} "
                                f"fetch failed (attempt {attempt}), retry in {delay}s: {exc}"
                            )
                            time.sleep(delay)
                    if last_exc is not None:
                        raise last_exc
                    requests += 1
                    time.sleep(0.2)
                    if df is None or df.empty:
                        empty_months += 1
                    else:
                        for trade_date_value, part in df.groupby("trade_date"):
                            trade_date = str(trade_date_value)
                            if self._store.exists(index_code, trade_date):
                                skipped_existing += 1
                                continue
                            self._store.write(index_code, trade_date, part)
                            success += 1
                    if processed == len(ranges) or processed % 50 == 0:
                        percent = processed / len(ranges) * 100
                        logger.info(
                            f"index_weight {index_code} 进度: {processed}/{len(ranges)} ({percent:.1f}%), "
                            f"成功 {success}, 空 {empty_months}, 跳过 {skipped_existing}"
                        )
                frontier = max(last, end) if last is not None else end
                rt.meta.update_last_date(meta_key, frontier)
                coverage_dates.append(frontier)
            except Exception as e:
                # 单指数失败不再 raise 出整个 job (2026-11-06): 原实现一 raise
                # 就抛到 run_sync, 后面 INDEX_CODES 全部不跑, 且**游标一个都不写**
                # —— 于是下一轮又从 first_date 扫 131 个窗口, 再撞同一个抖动日,
                # 无限重演 (实测 000905.SH / 000852.SH 的 sync_meta 至今无键,
                # 磁盘停在 20260731, 0831/0930/1030 三期数据上游有而我们没有)。
                # 现在: 记录失败、保留已写入的数据、继续下一个指数; 全部跑完再按
                # failures 统一报错 (cron 仍能看到非零), 不让一个指数拖垮其余。
                logger.error(f"index_weight {index_code} 同步失败 (跳过, 继续其它指数): {e}")
                rt.notifier.send(f"index_weight 同步失败\n指数：{index_code}｜{e}")
                failures.append(f"{index_code}: {e}")
                # 失败指数按"仍停在旧游标"计入 coverage, 不能让聚合键 index_weight
                # 被其它指数推到它的前面 (聚合键是 cheatsheet 用的"全指数覆盖"语义)。
                prev_last = rt.meta.get_last_date(meta_key)
                if prev_last is not None:
                    coverage_dates.append(prev_last)
                continue

        if coverage_dates:
            rt.meta.update_last_date("index_weight", min(coverage_dates))

        msg = (
            f"index_weight 同步完成\n"
            f"日期：{end}\n"
            f"写入 {success} 天｜空窗口 {empty_months}｜已存在 {skipped_existing}"
        )
        logger.info(msg)
        if failures:
            rt.notifier.send(msg)  # 有失败: 即时告警
        else:
            rt.notifier.send_success(msg)
        if failures:
            # 全部指数跑完后统一抛: 让 run_sync/cron 看到失败, 但不阻断其它指数。
            raise RuntimeError(
                f"index_weight 部分指数失败 {len(failures)}/{len(INDEX_CODES)}: "
                + "; ".join(failures)
            )


class IndexDailySyncJob(SyncJob):
    table_name = "index_daily"
    supports_date_range = True

    def __init__(self, fetch, store: DailyPartitionStore):
        self._fetch = fetch
        self._store = store

    def _max_partition_date(self) -> str | None:
        """磁盘上已有的最大分区日 (无游标时的回退基准)。

        动机 (2026-11-02 实测): index_daily 的 sync_meta 游标**从未写入过**,
        于是 `start` 每次都回退到 INDEX_DAILY_SPEC.first_date (19901219), 上游
        `index_daily` 对超长区间直接返回
        `[date_range_too_large] 历史区间超过单次安全范围，请按日期分段` ->
        11 个指数全部抛异常 -> all_frames 空 -> 在前置 return 里静默跳过 ->
        游标仍不写 -> 死循环空跑 (磁盘停在 20260813, 20260814 起 51 个交易日全缺)。
        无游标时必须看磁盘, 否则游标一丢就退化成全历史请求。

        坑 (本轮自踩, 已修): `DailyPartitionStore._dir` 存的是 **str** 而非 Path
        (`self._dir: str`), `str.glob` 抛 AttributeError —— 若用宽 except 吞掉,
        本函数会恒返回 None, 静默把整个修复变成空操作 (测试里 tmp_path 是 Path,
        所以单测看不见这个差异)。这里显式 Path() 且不吞异常。
        """
        parts = [p.name.split("=", 1)[1]
                 for p in Path(self._store._dir).glob("date=*")
                 if p.name.startswith("date=") and "=" in p.name]
        return max(parts) if parts else None

    def run(self, rt: SyncRuntime, start_date=None, end_date=None) -> None:
        today = rt.calendar.today()
        last = rt.meta.get_last_date("index_daily")

        if start_date is None:
            if last is None:
                # 游标缺失: 从磁盘分区 max 续, 不要退到 first_date (会触发
                # 上游 date_range_too_large, 见 _max_partition_date 注释)。
                last = self._max_partition_date()
            start = dateutil.add_days(last, 1) if last else INDEX_DAILY_SPEC.first_date
            end = today
            if start > end:
                logger.info("index_daily 已是最新，无需同步")
                return
        else:
            start = start_date
            end = end_date or today
            if start > end:
                raise ValueError("start_date must be on or before end_date")

        # 上游 index_daily 对超长 (start,end) 返回 [date_range_too_large], 必须分段。
        # 实测: 19901219~2026xxxx 必失败; 20100101~2026xxxx 可成功。
        # 取远低于边界的 3 年窗口, 保证任何 code/任何网络状态下都落在安全区。
        windows = _chunk_range(start, end, years=3)

        logger.info(
            f"index_daily 同步开始: {start} ~ {end}, {len(INDEX_DAILY_CODES)} 个指数, "
            f"{len(windows)} 个子窗口"
        )
        all_frames = []
        errors: list[tuple[str, Exception]] = []
        for ts_code in INDEX_DAILY_CODES:
            for (win_start, win_end) in windows:
                last_exc: Exception | None = None
                df = None
                for attempt, delay in enumerate((*_RETRY_DELAYS, None), start=1):
                    try:
                        df = self._fetch(ts_code, win_start, win_end)
                        last_exc = None
                        break
                    except Exception as e:  # noqa: BLE001
                        last_exc = e
                        if delay is None:
                            break
                        logger.warning(
                            f"index_daily {ts_code} {win_start}~{win_end} "
                            f"(attempt {attempt}) 重试 in {delay}s: {str(e)[:90]}"
                        )
                        time.sleep(delay)
                time.sleep(0.2)
                if last_exc is not None:
                    logger.error(
                        f"index_daily {ts_code} {win_start}~{win_end} 拉取失败: {last_exc}"
                    )
                    errors.append((f"{ts_code} {win_start}~{win_end}", last_exc))
                    continue
                if df is not None and not df.empty:
                    all_frames.append(df)

        if not all_frames:
            # 区分「上游真的没有数据」与「全部请求都失败」。后者必须 fail-loud:
            # 原实现两种情形都只打一行 "无数据，跳过" 并 return, 是这条静默空跑
            # 能持续数周无人发现的直接原因 (cron/调度器只看退出码)。
            if errors:
                rt.notifier.send(
                    f"index_daily 全部拉取失败\n首个错误：{errors[0][0]}｜{errors[0][1]}"
                )
                raise RuntimeError(
                    f"index_daily: {len(errors)} 个 code×窗口 全部拉取失败; "
                    f"首个: {errors[0][0]} -> {errors[0][1]}"
                )
            msg = "index_daily 无数据，跳过"
            logger.info(msg)
            rt.notifier.send_success(msg)
            return

        combined = pd.concat(all_frames, ignore_index=True)
        success = skipped_existing = total_rows = 0
        frontier = last
        first_written = last_written = None

        for trade_date_value, part in combined.groupby("trade_date"):
            trade_date = str(trade_date_value)
            if self._store.exists(trade_date):
                skipped_existing += 1
                continue
            self._store.write(trade_date, part.reset_index(drop=True))
            if frontier is None or trade_date > frontier:
                rt.meta.update_last_date("index_daily", trade_date)
                frontier = trade_date
            total_rows += len(part)
            if first_written is None:
                first_written = trade_date
            last_written = trade_date
            success += 1

        date_range = (
            f"{first_written} ~ {last_written}" if success > 1
            else (first_written or end)
        )
        msg = (
            f"index_daily 同步完成\n"
            f"日期：{date_range}\n"
            f"写入 {success} 天 / {total_rows} 条记录｜已存在 {skipped_existing}"
        )
        logger.info(msg)
        rt.notifier.send_success(msg)


def build_jobs(cfg, fetcher) -> list[SyncJob]:
    d = cfg.data_dir
    return [
        IndexWeightSyncJob(
            fetch=fetcher.fetch_index_weight,
            store=IndexWeightStore(d / "index" / "index_weight"),
        ),
        IndexDailySyncJob(
            fetch=fetcher.fetch_index_daily,
            store=DailyPartitionStore(d / "index" / "index_daily"),
        ),
        CalendarDateSyncJob(
            table_name=IDX_ANNS_SPEC.name,
            spec=IDX_ANNS_SPEC,
            fetch=fetcher.fetch_idx_anns,
            store=DailyPartitionStore(d / "index" / "idx_anns"),
            write_empty=True,
        ),
    ]
