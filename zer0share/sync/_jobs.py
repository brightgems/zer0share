"""
sync/_jobs.py — Abstract and concrete sync job implementations.

SyncJob          ABC with table_name, supports_date_range, abstract run()
DailySyncJob     Daily-partitioned table sync (loops over trading days)
SnapshotSyncJob  Single-file snapshot table sync
"""
import os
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
# 上游 upstream_pool_exhausted 是**对端资源池拥塞** (2026-11 实测: margin 每晚
# 同点 4 连败 5/15/45s 全撞同一堵墙, 事后直取同一请求却正常返回)。短退避等于
# 没退 —— 拥塞窗口以分钟计, 用 4 倍阶梯让它过去。
_POOL_RETRY_DELAYS = (30, 120, 300)


def _retry_delays(exc: Exception) -> tuple:
    return _POOL_RETRY_DELAYS if "pool_exhausted" in str(exc) else _RETRY_DELAYS

# ---- 残页守卫 (t115, 2026-11-06) -------------------------------------------
# 上游偶发"半页"响应: 实测 adj_factor 20261103 只回 3 行 (正常 5582)、
# 20261104 回 6 行; daily_kline 20261104 回满 5000 行 (=被截断, 正常 5572)。
# 原实现照单落盘, 且 store.exists() 让此后每轮整表跳过该日 -> 残页永久固化,
# 下游 (复权/前复权换算、指数成分) 静默拿到残缺截面。
#
# 判定口径: 新数据 distinct ts_code 数 / 参照 (最近 5 个已落盘分区里最大的
# code 数) < TRUNC_MIN_COVERAGE 即视为残页。取 max 而非最近一日, 是为了不被
# "上一个残页分区"带偏。参照 code 数 < TRUNC_REF_FLOOR 时不判 —— suspend_d /
# stock_st / top_list 这类天然稀疏表不适用比例判据。
TRUNC_MIN_COVERAGE = float(os.environ.get("ZER0SHARE_TRUNC_MIN_COVERAGE", "0.90"))
TRUNC_REF_FLOOR = int(os.environ.get("ZER0SHARE_TRUNC_REF_FLOOR", "500"))
TRUNC_REF_LOOKBACK = 5

# ---- 空响应探针 (t118, 2026-11-06) -----------------------------------------
# t115 的残页守卫第一行就是 `df.empty -> return None`, 恰好放过反向形态:
# 上游对**有数据的交易日**回一个空响应, write_empty=True 的表把它写成"权威空分区",
# store.exists() 之后每轮整表跳过该日 -> 永久丢失且零报错。
# 实测: block_trade 20261102/03/04/06 磁盘 0 行, 同 token 直取 86/81/122/49 行;
# stock_st 20261106 磁盘 0 行直取 197 只; suspend_d 20261106 + 0814/17/18/20/21
# 磁盘 0 行直取 3/5/5/7/6 行。block_trade 另有 1102/03/04 连 3 天。
# 判定: 同一 (表, 日期) 连续 N 轮都取到空才接受为"真无数据"(table 天然可能 0 行,
# 例如确实无大宗交易/无停牌), 计数落 meta.duckdb 跨轮持久。
EMPTY_CONFIRM_ROUNDS = int(os.environ.get("ZER0SHARE_EMPTY_CONFIRM_ROUNDS", "2"))


def _truncated_partition(store, df: pd.DataFrame | None,
                         trade_date: str | None = None) -> str | None:
    """df 是否为"残页"响应。是则返回原因字符串, 否则 None。

    只对 DailyPartitionStore 生效 (Snapshot/IndexWeight 不经过逐日循环)。

    参照的时间局部性 (2026-11-12 fut_settle 死锁驱动): 原来参照恒取**磁盘最后
    5 个分区** —— 回补 2017 年时拿 2026 年横截面当参照, 实测 fut_settle 2017
    年真实截面 ~297 只 vs 2026 年 898 只 = 0.33 < 0.9, 满屏误判残页 -> 拒收
    -> 游标永不推进 -> 每晚撞同一堵墙 (上游直取 20170613 就是 297 行, 数据没错)。
    传入 trade_date 后参照取「不晚于该日的最近 lookback 个分区」, 横截面规模
    与被检日同时代; 参照 < TRUNC_REF_FLOOR 时不判的规则顺带保护早年稀疏期。

    代码列 (2026-11-07): 原来硬取 `ts_code`, 但 fut_holding / fut_wsr /
    fut_weekly_detail 的代码列叫 `symbol` (fut_weekly_detail 干脆没有) ——
    这些表 guard 直接 return None, 截断完全看不见。实测 fut_holding 主端点
    单次封顶 4000 行, 2026 全部 200 个分区**精确 4000 行**, 上游真值 10,811,
    少 63%, 守卫一声没吭。改: 依次试 ts_code / symbol。
    """
    if df is None or df.empty:
        return None
    code_col = next((c for c in ("ts_code", "symbol") if c in df.columns), None)
    if code_col is None:
        return None
    new_codes = len(set(df[code_col].dropna().astype(str)))
    ref = 0
    try:
        parts = store.partitions()
        if trade_date is not None:
            # 只看被检日**及之前**的分区: 回补历史时未来的横截面不是参照。
            parts = [p for p in parts if p <= trade_date]
        parts = parts[-TRUNC_REF_LOOKBACK:]
        for d in parts:
            c = store.code_count(d)
            if c and c > ref:
                ref = c
    except Exception:  # noqa: BLE001 — 拿不到参照就不拦 (宁放过不误杀)
        return None
    # 判据的"稠密"是**表**的属性 (参照分区 code 数), 不是本次响应的属性 ——
    # 用 new_codes 当门槛会漏掉最典型的情形 (3 行残片 vs 5582 行正常)。
    if ref < TRUNC_REF_FLOOR:
        # 稀疏表 (suspend_d / stock_st / top_list) 或冷启动无参照: 不判。
        return None
    if new_codes < ref * TRUNC_MIN_COVERAGE:
        return (f"新 {new_codes} 只 / 参照 {ref} 只 = "
                f"{new_codes / ref:.3f} < {TRUNC_MIN_COVERAGE}")
    return None

# ---- 自动模式的推进预算 (2026-11-04 实测驱动) ---------------------------
# 背景: 游标修复 (reconcile_cursor/advance_frontier) 之后, "游标卡在第一个空洞"
# 意味着**每晚都要从那个空洞重新扫到 today**。对 sw_daily (空洞 3581 天, 卡在
# 20181224) 实测就是每晚 7.6h 全历史重扫, 把同批次其它表全挤掉 (2026-11-03
# 16:00 那轮: 16:00 起跑, 23:37 仍在 sw_daily, batch 腿 26 张表一秒没跑)。
#
# 所以游标语义正确之后, 还必须有"单轮推进上限": 每晚只补前 N 个空洞, 补完即停,
# 让出时间给其它表; 游标单调前进, 若干轮自然收敛。env 可覆盖 (回补时调大)。
MAX_AUTO_DAYS_PER_RUN = int(os.environ.get("ZER0SHARE_MAX_AUTO_DAYS", "250"))

# 连续失败/空 N 次即中止本轮: 上游 upstream_pool_exhausted 时逐日重试 6500 天
# 毫无收益, 只会把整个 sync 窗口吃满。中止后游标停在最后一个真落盘日, 下轮续。
MAX_CONSECUTIVE_FAILURES = int(os.environ.get("ZER0SHARE_MAX_CONSEC_FAIL", "30"))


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


def plan_auto_window(dates: list[str], auto: bool,
                     budget: int | None = None) -> list[str]:
    """自动模式下截断本轮要处理的日期清单 (显式区间不动)。

    见 MAX_AUTO_DAYS_PER_RUN 的动机: 游标卡在空洞后, 不截断就是每晚全历史重扫,
    把同批次其它表挤死。游标只跨过真落盘日, 所以截断不会造出新空洞 —— 下一轮
    从这里继续。
    """
    if not auto or budget is None or len(dates) <= budget:
        return dates
    logger.warning(
        f"自动模式单轮推进上限 {budget} 天: 本轮只处理 {dates[0]}~{dates[budget - 1]}, "
        f"剩余 {len(dates) - budget} 天留给下一轮"
    )
    return dates[:budget]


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

        # 自动模式的推进预算只该限制**要打请求的天数**, 不该限制扫过的日历天数。
        # 2026-11-15 实测: fut_settle 历史分区其实已齐 (2019-05 起只缺最近 8 天),
        # 游标却停在 20190520 —— 每轮从游标扫 250 天全是 store.exists 命中,
        # success=0 / skipped=250, 连跑 8 轮才追上今天, 每轮 7s 白转还占预算。
        # 这里先把磁盘已覆盖的前缀摘掉, 让预算落在第一个真缺口上。
        if start_date is None and self.store is not None:
            covered = 0
            while covered < len(trading_days) and self.store.exists(trading_days[covered]):
                covered += 1
            if covered:
                trading_days = trading_days[covered:]

        trading_days = plan_auto_window(trading_days, auto=start_date is None,
                                        budget=MAX_AUTO_DAYS_PER_RUN)

        if not trading_days:
            logger.info(f"{self.spec.name}: 区间内全部日期均已在盘, 无需取数")
            rt.meta.update_last_date(self.spec.name, end)
            return

        logger.info(
            f"{self.spec.name}: start {start} ~ {end}, "
            f"trading_days={len(trading_days)}"
        )

        success = 0
        total_rows = 0
        empty = 0
        skipped_existing = 0
        consec_fail = 0
        aborted = False
        current_meta = rt.meta.get_last_date(self.spec.name)
        cursor_before = current_meta
        started_at = time.monotonic()

        for i, trade_date in enumerate(trading_days):
            if self.store.exists(trade_date):
                skipped_existing += 1
                continue

            last_exc: Exception | None = None
            attempt = 0
            for attempt in range(1, len(_RETRY_DELAYS) + 2):
                try:
                    df = self.fetch(trade_date)
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    delays = _retry_delays(exc)
                    if attempt > len(delays):
                        break
                    delay = delays[attempt - 1]
                    logger.warning(
                        f"{self.spec.name}: fetch failed on {trade_date} "
                        f"(attempt {attempt}), retry in {delay}s: {exc}"
                    )
                    time.sleep(delay)
            if last_exc is not None:
                logger.error(f"{self.spec.name}: fetch failed on {trade_date} after {attempt} attempts: {last_exc} (游标: {current_meta})")
                rt.notifier.send(
                    f"{self.spec.name} 同步失败\n"
                    f"日期：{trade_date}｜{last_exc}"
                )
                raise last_exc

            time.sleep(0.2)

            # 残页守卫 (2026-11-06 t115): 上游偶发只回一页残片 (实测 adj_factor
            # 20261103 回 3 行 / 20261104 回 6 行, daily_kline 20261104 回满页
            # 5000 行=被截断)。原实现照单落盘 -> 该日分区永久固化 (store.exists
            # 让次日整表跳过该日), 下游拿到 3 行的复权因子表且零告警。
            # 判定: 新数据 distinct ts_code 数 < 参照分区(最近已落盘日)的
            # TRUNC_MIN_COVERAGE; 参照分区太小时不判 (suspend_d 这类天然稀疏表)。
            # 命中即按「该日无数据」处理 —— 不落盘、不推游标、计入 consec_fail,
            # 让本轮后续/下一轮重取。
            trunc = _truncated_partition(self.store, df, trade_date)
            truncated = trunc is not None
            if truncated:
                logger.error(
                    f"{self.spec.name}: {trade_date} 上游返回残页 "
                    f"({trunc}) -> 拒绝落盘, 游标不推进"
                )
                df = None

            if df is not None and not df.empty:
                self.store.write(trade_date, df)
                success += 1
                total_rows += len(df)
                consec_fail = 0
                rt.meta.clear_empty_attempt(self.spec.name, trade_date)
            elif self.write_empty and not truncated:
                # 空响应探针 (t118, 2026-11-06): 上游对**有数据的交易日**偶发回空,
                # 且同 token 稍后直取就有数。原实现把这发空响应写成"权威空分区",
                # 此后 store.exists() 让每轮整表跳过该日 -> 永久丢失 + 零报错。
                # 实测: block_trade 1102/03/04/06 磁盘 0 行, 直取 86/81/122/49 行;
                # stock_st 1106 磁盘 0 行直取 197 只; suspend_d 1106 及 0814 等 6 天同。
                # 这里连续 EMPTY_CONFIRM_ROUNDS 轮都取到空才接受为"真无数据"。
                # 计数落在 meta.duckdb (empty_probe), 跨轮持久 —— 否则每轮重启都从 1
                # 开始, 该日永远不接受、游标永远卡住。
                # 残页 (truncated) 不走这条: 残页是"有数据但残缺", 绝不能写成空分区。
                attempts = rt.meta.bump_empty_attempt(self.spec.name, trade_date)
                if attempts < EMPTY_CONFIRM_ROUNDS:
                    logger.error(
                        f"{self.spec.name}: {trade_date} 上游返回空 "
                        f"(第 {attempts}/{EMPTY_CONFIRM_ROUNDS} 轮) -> 暂不落盘, 游标不推进"
                    )
                    empty += 1
                    consec_fail += 1
                else:
                    self.store.write(trade_date, pd.DataFrame())
                    rt.meta.clear_empty_attempt(self.spec.name, trade_date)
                    logger.info(
                        f"{self.spec.name}: {trade_date} 连续 {attempts} 轮空 "
                        f"-> 判定为真无数据, 落空分区并放行游标"
                    )
                    empty += 1
                    consec_fail += 1
            else:
                empty += 1
                consec_fail += 1

            # 上游整体不可用 (upstream_pool_exhausted / rate_limited) 时逐日空转
            # 毫无收益: 实测 sw_daily 从 20181225 一路空跑到 6501 天, 7.6h 吃满整个
            # sync 窗口。连续空/失败到阈值就中止本轮, 游标停在最后真落盘日, 下轮续。
            if consec_fail >= MAX_CONSECUTIVE_FAILURES:
                logger.error(
                    f"{self.spec.name}: 连续 {consec_fail} 天无数据, 本轮提前中止 "
                    f"(停在 {trade_date}) —— 上游大概率整体不可用, 下轮从游标续"
                )
                rt.notifier.send(
                    f"{self.spec.name} 本轮提前中止\n"
                    f"连续 {consec_fail} 天无数据｜停在 {trade_date}"
                )
                trading_days = trading_days[:i + 1]
                aborted = True
                break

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
            f"{'ABORTED(consec_empty) ' if aborted else ''}"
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
        # t258c 合并: 无缺口走上游 send_success(每日汇总), 有未落盘日走 send(即时告警)
        (_notify := (rt.notifier.send if uncovered else rt.notifier.send_success))(
            f"{self.spec.name} 同步完成\n"
            f"日期：{date_range}\n"
            f"写入 {success} 天 / {total_rows} 条记录｜空 {empty}｜已存在 {skipped_existing}｜耗时 {_format_duration(elapsed)}"
            f"{tail}"
        )

        # 零进度告警 (2026-11-14 t189): 一整轮 success=0 且游标原地不动、却仍有未落盘日,
        # 说明这一轮**一个字都没推进**。etf_share_size 就是这样静默停更一个月:
        # 每晚只有一行 INFO `success=0 empty=1 skipped=249`, 没有任何 ERROR, 没人发现。
        # 判据刻意不用 success==0 单独成立 —— 收敛后的正常轮次也是 success=0
        # (全 skipped、uncovered 为空), 那种情况不能报。
        if (success == 0 and not aborted and uncovered
                and frontier == cursor_before):
            streak = rt.meta.bump_zero_progress(self.spec.name)
            logger.error(
                f"{self.spec.name}: 本轮零进度 (success=0 且游标停在 {frontier}, "
                f"未落盘 {len(uncovered)} 天) — 第 {streak} 轮连续零进度。"
                f"首日 {uncovered[0]}, 上游可能对该日恒定失败/返回空, "
                f"或 write_empty 配置与表的数据稀疏性不匹配。"
            )
            rt.notifier.send(
                f"⚠️ {self.spec.name} 连续 {streak} 轮零进度\n"
                f"游标停在 {frontier}, 未落盘 {len(uncovered)} 天 "
                f"({uncovered[0]} ~ {uncovered[-1]})"
            )
        else:
            rt.meta.clear_zero_progress(self.spec.name)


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
            attempt = 0
            for attempt in range(1, len(_RETRY_DELAYS) + 2):
                try:
                    df = self.fetch(ann_date)
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    delays = _retry_delays(exc)
                    if attempt > len(delays):
                        break
                    delay = delays[attempt - 1]
                    logger.warning(
                        f"{self.spec.name}: fetch failed on {ann_date} "
                        f"(attempt {attempt}), retry in {delay}s: {exc}"
                    )
                    time.sleep(delay)
            if last_exc is not None:
                logger.error(f"{self.spec.name}: fetch failed on {ann_date} after {attempt} attempts: {last_exc} (游标: {current_meta})")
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
        rt.notifier.send_success(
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
        rt.notifier.send_success(
            f"{self.spec.name} 同步完成\n"
            f"日期：{today}｜{len(df)} 行"
        )
