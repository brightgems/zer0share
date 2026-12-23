"""
sync/_batch.py — 批量取数型 sync job (吸收原 bulk 引擎的能力)。

由来: 原先 zer0share 有两套同步引擎 — `sync` (job 引擎, 逐日游标+重试+通知)
与 `sync-bulk` (bulk 引擎, 多日批量拉取+预算控制+内存安全写入)。两者表名
不重叠但代码重复, 且 bulk 侧 30 张表在 catalog 无规范声明、写旧单文件路径。

本模块把 bulk 的能力吸收进 job 引擎: BatchSyncJob 与 DailySyncJob 一样是
SyncJob (有 table_name / supports_date_range / run), 由同一套 sync 命令驱动,
但取数方式分三种:

  kind="date"    按日期批量拉多天 (batch_by_date) → store.merge() 写分区
  kind="stock"   按股票批量拉多只 (batch_by_stock) → store.merge() 写分区
  kind="quarter" 按季度拉 (batch_by_quarter) → store.merge() 写分区
  kind="snapshot" 一次性接口 (batch_snapshot) → SnapshotStore 写单文件

写入统一走 storage.DailyPartitionStore.merge(): 覆盖合并 (按业务主键去重,
keep=last) + schema 对齐 + 原子替换 + row-group 控制。原先这些逻辑散在
bulk.write_partitions 里, 现已上移到 storage 层成为所有 writer 的共享原语。

5000 行截断防护: Tushare 单次上限 5000 行, 满页即静默丢数据。所有按日取数
都走自动翻页 — 首屏恰为 5000 行时继续 offset 翻页 (paginate=None 自动模式)。
实测 adj_factor 单日真实 5578 行, 不翻页只拿到 5000 (丢 578 行 ≈ 10%)。
"""
import time
import datetime as dt
import os
from typing import Callable

import pandas as pd
from loguru import logger

import zer0share.dateutil as dateutil
from zer0share.query.repository import DailyTableSpec
from zer0share.storage import DailyPartitionStore, SnapshotStore
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import (
    EMPTY_CONFIRM_ROUNDS,
    SyncJob,
    PROGRESS_INTERVAL,
    advance_frontier,
    reconcile_cursor,
)

# 流式落盘阈值: 每攒够这么多天/行就 merge 一次, 避免长历史回溯
# (数千天) 时一次中断丢光全部进度。trade_cal 实测单日约 20 行,
# moneyflow 单日约 5575 行 —— 取行阈值兜住「天少但行多」的表。
# 50 天 ≈ shibor 100 秒, 中断最多损失一批。
BATCH_FLUSH_DAYS = 50
BATCH_FLUSH_ROWS = 500_000
HEARTBEAT_SECONDS = 300.0  # 长跑心跳间隔, 避免 50 天窗口内静默像卡死

# 窗口接口 (kind="window") 单次请求的日期间隔上限。
# 实测 (2026-11-15): shibor start~end 365 天正常返回, 730 天被上游拒
# `[date_range_too_large] 历史区间超过单次安全范围, 请按日期分段`。
# 取 365 留一倍安全余量; 真回补全历史时按此分段连打。
WINDOW_CHUNK_DAYS = int(os.environ.get("ZER0SHARE_WINDOW_CHUNK_DAYS", "365"))

# 单表单轮时长上限 (秒, env 可覆盖; 0 = 不限)。
# 动机 (2026-11-06 实测): `run_sync` 的 budget_seconds 只在**表与表之间**判断,
# 一张表内部跑多久都不管。top10_floatholders (kind=stock, 5921 只 × ~2.5s/只)
# 单表实测 7500s 仍未过半 -> 整轮 sync 从 11-04 16:00 跑到 11-06 03:16 (35h),
# 一直占着 meta.duckdb 单写锁, 次日 16:00 的 cron 抢锁, 12 张批量表一秒没跑。
# 逐只/逐日循环里检查耗时, 超限即收尾落盘 (已取到的部分不丢), 下轮从游标续。
MAX_TABLE_SECONDS = float(os.environ.get("ZER0SHARE_MAX_TABLE_SECONDS", "3600"))

# 单表上限的运行时覆盖 (run_sync 用「本批剩余预算」收紧它)。
# 动机: 上面那个常量只是兜底, 真正要保证的是「整轮不超过 budget_seconds」。
# run_sync 的预算检查只在**表与表之间**, 单表超支就整轮超支 —— 35h 那轮正是
# 一张 kind=stock 的表 (5921 只 × 2.5s) 把预算彻底架空。
_CAP_OVERRIDE: float | None = None


def set_cap_override(seconds: float | None) -> None:
    """本轮单表时长上限覆盖 (None = 用 MAX_TABLE_SECONDS)。"""
    global _CAP_OVERRIDE
    _CAP_OVERRIDE = seconds


def effective_cap() -> float:
    """当前生效的单表时长上限 (秒; <=0 表示不限)。"""
    cap = MAX_TABLE_SECONDS if _CAP_OVERRIDE is None else _CAP_OVERRIDE
    return float(cap)


# t372: full_stock 增量模式的窗口回看天数。窗口按 end_date（报告期）过滤，
# 而"旧报告期新公告"修订（t210 教训）挂旧 end_date，窗口必须往回盖住修订
# 滞后期：年报季修订前年数据、审计调整公告通常 ≤1 年。400 天 = 覆盖 4 个
# 报告期季 + 修订滞后。env ZER0SHARE_FIN_INCR_LOOKBACK 可调。
INCR_LOOKBACK_DAYS = 400
try:
    INCR_LOOKBACK_DAYS = int(os.environ.get("ZER0SHARE_FIN_INCR_LOOKBACK",
                                            INCR_LOOKBACK_DAYS))
except ValueError:
    pass

# t372: 全史兜底间隔（天）。距上次全史超过这么久，增量轮自动升级全史，
# 防增量窗口外的远古修订永久漏拉。env ZER0SHARE_FULL_SCAN_INTERVAL_DAYS。
FULL_SCAN_INTERVAL_DAYS = 90
try:
    FULL_SCAN_INTERVAL_DAYS = int(os.environ.get(
        "ZER0SHARE_FULL_SCAN_INTERVAL_DAYS", FULL_SCAN_INTERVAL_DAYS))
except ValueError:
    pass

# t372: 手动全史开关（sync --full-scan），run() 直接读取，避免改
# run_sync/pipeline 签名。
FULL_SCAN_FORCE: bool = False


def incr_window(last: str | None, today: str,
                lookback_days: int | None = None) -> tuple[str, str]:
    """t372 增量窗口: [max(spec起点, 游标-lookback), today]。

    游标为空 (首次) 时窗口从 spec.first_date 起 —— 增量模式自动退化为全史。
    """
    lb = INCR_LOOKBACK_DAYS if lookback_days is None else lookback_days
    win_end = today
    win_start = dateutil.add_days(last, -lb) if last else "19700101"
    return win_start, win_end


def should_full_scan(last_full_scan: str | None, today: str,
                     interval_days: int | None = None) -> bool:
    """t372 全史兜底判据: 从未全史 / 距今超过 interval_days ⇒ 本轮升级全史。"""
    iv = FULL_SCAN_INTERVAL_DAYS if interval_days is None else interval_days
    if not last_full_scan:
        return True
    return dateutil.add_days(last_full_scan, iv) < today


PAGE_SIZE = 5000        # Tushare 单次上限
MAX_PAGES = 200         # 单日翻页硬上限 (防死循环)
RETRY_DELAYS = (5, 15, 45)


# ---------------------------------------------------------------- 纯函数工具
# (从 bulk.py 原样搬来 — 吸收后所有取数路径共用)

def _err_key(err: BaseException) -> str:
    """把异常压成一个可读的错误分类键, 供批量汇总。

    tushare 的错误码在消息里 (如 upstream_pool_exhausted / unauthorized),
    比异常类名有信息量得多: 前者说明当天数据还没发布, 后者说明凭证失效要换 key。
    """
    msg = str(err)
    low = msg.lower()
    if "[" in msg and "]" in msg:
        code = msg[msg.index("[") + 1:msg.index("]")].strip()
        if code and " " not in code:
            return code
    for kw, label in [("unauthorized", "unauthorized(凭证/Token无效)"),
                      ("token已过期", "token已过期"),
                      ("token", "token(凭证/Token)"),
                      ("timeout", "timeout(网络)"),
                      ("connection", "connection(网络)")]:
        if kw in low:
            return label
    return f"{type(err).__name__}: {msg[:60]}"


def clean_df(df: pd.DataFrame) -> pd.DataFrame:
    """对象列清洗: 空串→None, 能整体转数值的列转成数值, 否则统一为字符串"""
    for col in df.columns:
        if df[col].dtype == "object":
            df[col] = df[col].replace("", None)
            try:
                converted = pd.to_numeric(df[col])
            except (ValueError, TypeError):
                converted = df[col]
            if converted.dtype != "object":
                df[col] = converted
            else:
                df[col] = df[col].astype(str)
    return df


def _fetch_paged(pro, api_name: str, params: dict, *, paginate=None,
                 page_size: int = PAGE_SIZE, max_pages: int = MAX_PAGES,
                 sleep: float = 0.15):
    """单日/单码取数 + 5000 行截断防护。返回 (df, err)。

    paginate=None (默认) 自动模式: 先普通取一页 (不带 offset), 若返回行数正好
    等于接口上限就继续 offset 翻页。"正好 5000 行" 既可能是真实满页也可能是被
    截断 — 不翻页就分不清, 误判成未截断会静默丢数据。
    paginate=True 强制翻页; paginate=False 强制不翻页。
    """
    fn = getattr(pro, api_name)
    if paginate is False:
        try:
            return fn(**params), None
        except Exception as e:  # noqa: BLE001 — 由上层按 err 分类处理
            return None, e

    if paginate is True:
        try:
            df = fn(**{**params, "offset": 0, "limit": page_size})
        except Exception as e:  # noqa: BLE001
            return None, e
    else:
        try:
            df = fn(**params)
        except Exception as e:  # noqa: BLE001
            return None, e
        if df is None or len(df) < page_size:
            return df, None

    parts, offset = [], 0
    if df is not None and len(df):
        parts.append(df)
        offset = len(df)
    while len(parts) < max_pages:
        try:
            nxt = fn(**{**params, "offset": offset, "limit": page_size})
        except Exception as e:  # noqa: BLE001
            return None, e
        if nxt is None or len(nxt) == 0:
            break
        parts.append(nxt)
        if len(nxt) < page_size:  # 取不满 → 已是最后一页
            break
        offset += len(nxt)
        time.sleep(sleep)
    if not parts:
        return None, None
    return pd.concat(parts, ignore_index=True), None


# cadence 表 (weekly/monthly) 的上游发布宽限窗口 (天) — 2026-11-21 实测:
# weekly 只在周五有分区, 而周五 16:00-17:08 那轮上游尚未发布当天数据
# (`weekly 20261114~20261120 需补 1/1 天` -> `接口全部返回空`), 同一周五的
# 数据要到次日下午直取 pro.weekly(trade_date='20261120') 才有 5651 行。
# monthly 同理 (月末当晚不一定出)。宽限内零产出属**预期形态**, 不该判失败:
# 否则 sync_zer0share.sh 每周五 exit 1, 把"还没发布"报成"同步坏了"。
# 宽限内不累 streak、不发告警、不计入 failed; 越过宽限仍零产出才按故障处理。
CADENCE_PUBLISH_GRACE_DAYS = 3


def _call_with_retry(fn: Callable, retries: int = 2, backoff: float = 3.0):
    """带重试的单次调用。返回 (result, err) — err 让上层区分「数据未就绪」
    与「凭证/网络故障」: 前者正常等待, 后者要告警。"""
    last = None
    for k in range(retries + 1):
        try:
            return fn(), None
        except Exception as e:  # noqa: BLE001
            last = e
            if k >= retries:
                return None, last
            time.sleep(backoff * (k + 1))
    return None, last


def quarter_ends(start: str, end: str) -> list[str]:
    """[start, end] 内的季末日期 (0331/0630/0930/1231), 格式 YYYYMMDD。"""
    s = dateutil.parse_date(start)
    e = dateutil.parse_date(end)
    out = []
    for year in range(s.year, e.year + 1):
        for md in ("0331", "0630", "0930", "1231"):
            d = f"{year}{md}"
            if s.strftime("%Y%m%d") <= d <= e.strftime("%Y%m%d"):
                out.append(d)
    return out


# 财报类「按报告期拉」的回看期数。报告期结束后 1~2 个月才陆续披露, 所以
# 日常增量必须回看最近 2 期 (当期 + 上期补披露), 不能只按窗口里的季末。
FIN_PERIODS_LOOKBACK = int(os.environ.get("ZER0SHARE_FIN_PERIODS", "2"))
# 自动模式下最多扫几期, 防止陈旧游标把一轮拖成全历史 (显式回补不受此限)。
AUTO_FIN_PERIODS = int(os.environ.get("ZER0SHARE_AUTO_FIN_PERIODS", "4"))


def recent_periods(today: str, lookback: int) -> list[str]:
    """今天之前 (含) 最近 lookback 个报告期, 升序。"""
    y = int(today[:4])
    out = []
    for yy in (y, y - 1, y - 2):
        for md in ("1231", "0930", "0630", "0331"):
            d = f"{yy}{md}"
            if d <= today:
                out.append(d)
    return sorted(out)[-lookback:] if lookback > 0 else []


# ---------------------------------------------------------------- job 实现

class BatchSyncJob(SyncJob):
    """批量取数型 sync job — 对应原 bulk 引擎的按日/按股/按季/快照四类表。

    与 DailySyncJob 的差别只在取数粒度: DailySyncJob 逐日调 fetch(date)
    再逐日写分区; BatchSyncJob 一次拉多天/多只全量数据, 统一 merge 进分区。
    两者共用同一套 run 骨架 (游标/重试/进度/通知/日期区间校验), 因此命令行
    行为一致: 都支持 --start-date/--end-date, 都记 MetaStore 游标。
    """

    def __init__(
        self,
        table_name: str,
        spec: DailyTableSpec,
        pro,
        store: DailyPartitionStore,
        *,
        kind: str = "date",
        api_name: str | None = None,
        date_col: str = "trade_date",
        codes: list[str] | None = None,
        paginate=None,
        supports_date_range: bool = True,
        sleep: float = 0.15,
        extra_params: dict | None = None,
        trading_days_from=None,
        cadence: str | None = None,
        heal_thin: bool = False,
        query_col: str | None = None,
        page_size: int | None = None,
    ):
        self.table_name = table_name
        self.spec = spec
        self._pro = pro
        self.store = store
        self.kind = kind
        # t372: full_stock 第 6 项 mode="incremental" → 默认按窗口增量取数，
        # 全史保留为兜底 (超期自动升级 / --full-scan 强制)。registry 是 tuple。
        self.incr_mode = (isinstance(spec, tuple) and len(spec) > 6
                          and spec[6] == "incremental")
        self.api_name = api_name or table_name
        self.date_col = date_col
        # 查询列 ≠ 分区列 (t210): dividend 上游按 ann_date(公告日) 出数,
        # 分区/merge 却必须落在 end_date(报告期)。None = 与 date_col 相同。
        self.query_col = query_col or date_col
        self.codes = codes or []
        self.paginate = paginate
        # 上游单请求行数上限可能小于全局 PAGE_SIZE (t213: fina_indicator 逐只
        # 无窗口 limit=5000 仍只回 100 行, offset 翻页可用)。设小 page_size
        # 后自动翻页以该页大小判满, 防止把 100 行截断当成真实全史。
        self.page_size = page_size or PAGE_SIZE
        self.supports_date_range = supports_date_range
        self.sleep = sleep
        self.extra_params = extra_params or {}
        # 本轮是否因单表时长上限提前收尾 (供上层区分 DEFERRED 与失败)
        self._truncated = False
        # trading_days_from(exchange, start, end) -> list[str]; 默认用日历近似
        self._trading_days_from = trading_days_from
        # cadence: "week"/"month" 时把交易日收敛成周/月末, 只对这些日子取数
        # (weekly/monthly 接口按 trade_date 一次返全市场, 见 _cadence_days)
        self.cadence = cadence
        # heal_thin: 已存在但行数明显偏少的分区要重拉 (残页分区自愈)
        self.heal_thin = heal_thin
        # t372: 本轮是否走增量窗口 (run() 起点决定; _fetch_codes 读取)
        self._windowed = False
        self._win_start = ""
        self._win_end = ""
        # t372-review: ckpt 键的轮次不变量锚 (全史轮=19900101, 增量轮=轮初
        # 游标)。窗口 win_start 随游标每日漂移, 不能当 ckpt 锚。
        self._ckpt_anchor = None

    # ---- 取数 ------------------------------------------------------------
    def _confirm_empty_day(self, d: str, rt: "SyncRuntime | None") -> bool:
        """权威空分区 (t214, 同 t189 daily 引擎): 上游连续 EMPTY_CONFIRM_ROUNDS
        轮对该日干净返回 0 行 (不是接口报错) -> 落空分区留痕、放行游标。

        不落分区时 store.exists 恒 False, 该日每轮被重求且整轮零进度 ERROR
        (stk_managers 11-19 三个公告断日, 12 连轮零进度)。写空仅限:
          - 无错返回 (err is None 由调用点保证) 且 query_col == date_col
            (公告日查询/报告期分区的表, 按查询日落分区是错的);
          - d < today (当天上游可能还没出数, 不能提前判死)。
        空分区只是"上游已权威回答暂无数据", 后续上游补数 merge 照常覆盖。
        """
        if (rt is None or rt.meta is None
                or self.query_col != self.date_col
                or d >= rt.calendar.today()):
            return False
        attempts = rt.meta.bump_empty_attempt(self.spec.name, d)
        if attempts < EMPTY_CONFIRM_ROUNDS:
            logger.info(
                f"{self.spec.name}: {d} 上游干净空响应 "
                f"(第 {attempts}/{EMPTY_CONFIRM_ROUNDS} 轮) -> 暂不落盘"
            )
            return False
        self.store.write(d, pd.DataFrame())
        rt.meta.clear_empty_attempt(self.spec.name, d)
        logger.info(
            f"{self.spec.name}: {d} 连续 {attempts} 轮干净空 "
            f"-> 判定真无数据, 落空分区并放行游标"
        )
        return True

    def _fetch_dates(self, dates: list[str], rt: "SyncRuntime | None" = None):
        """按日期批量拉取。

        流式分批落盘: 每 BATCH_FLUSH_DAYS 天 (或累计 BATCH_FLUSH_ROWS 行)
        就 merge 一次, 中断最多丢当前批次而非全部进度 —— 长历史回溯
        (数千天) 时这是必需的, 否则一次 kill 就前功尽弃。
        返回 (df | None, err_summary); df 非 None 时表示最后一批待写。
        """
        all_dfs, errs, empty = [], {}, 0
        pending: list = []          # 未落盘的 DataFrame
        pending_days: list[str] = []
        written_days, written_rows = 0, 0
        started = time.monotonic()
        last_beat = started
        for i, d in enumerate(dates):
            df, err = _fetch_paged(
                self._pro, self.api_name, {self.query_col: d, **self.extra_params},
                page_size=self.page_size, paginate=self.paginate, sleep=self.sleep,
            )
            # 网络类失败原地退避重试 (2026-11-14): 上游 tl.kaixin8.top 单次请求
            # 超时/池耗尽很常见 (实测同一天首次 Read timed out、20s 后重试返
            # 5651 行)。原实现单次失败即记为失败日, 而按日表一天就是一个分区 ——
            # 周线/月线一天只有一次机会, 一次网络抖动就永久缺一个分区。
            # 参数类错误不重试 (重试无意义, 只会拖长整轮)。
            for _attempt in range(3):
                if err is None:
                    break
                msg = str(err)
                if not any(k in msg.lower() for k in
                           ("timeout", "connection", "pool_exhausted", "rate_limited",
                            "timed out", "稍后重试")):
                    break
                time.sleep(RETRY_DELAYS[min(_attempt, len(RETRY_DELAYS) - 1)])
                df, err = _fetch_paged(
                    self._pro, self.api_name, {self.query_col: d, **self.extra_params},
                    page_size=self.page_size, paginate=self.paginate, sleep=self.sleep,
                )
            if err is not None:
                errs[_err_key(err)] = errs.get(_err_key(err), 0) + 1
            elif df is not None and len(df) > 0:
                pending.append(df)
                pending_days.append(d)
            else:
                empty += 1
                # 干净空 -> 尝试留痕 (t214): 连续确认的上游真空落空分区放行
                # 游标, 否则公告断档日会永久重求 + 每轮 zero_progress ERROR。
                self._confirm_empty_day(d, rt)
                pending_days.append(d)
            time.sleep(self.sleep)
            _flush_ok = (
                len(pending_days) >= BATCH_FLUSH_DAYS
                or sum(len(x) for x in pending) >= BATCH_FLUSH_ROWS
            )
            if _flush_ok and pending and rt is not None and self.store is not None:
                written_days += self._flush(pending, pending_days, rt)
                written_rows += sum(len(x) for x in pending)
                all_dfs.extend(pending)
                pending, pending_days = [], []
            if (i + 1) % PROGRESS_INTERVAL == 0:
                total = written_rows + sum(len(x) for x in pending)
                logger.info(
                    f"{self.table_name}: ...{d} ({total:,} rows, "
                    f"落盘 {written_days} 天, {i + 1}/{len(dates)}, "
                    f"{time.monotonic() - started:.0f}s)"
                )
                last_beat = time.monotonic()
            elif time.monotonic() - last_beat >= HEARTBEAT_SECONDS:
                # 长历史回溯时 50 天可能要几分钟, 加时间心跳避免看起来卡死
                logger.info(
                    f"{self.table_name}: ...{d} (进行中, {i + 1}/{len(dates)} 天, "
                    f"落盘 {written_days} 天, {time.monotonic() - started:.0f}s)"
                )
                last_beat = time.monotonic()
            _cap = effective_cap()
            if _cap > 0 and time.monotonic() - started >= _cap:
                # 单轮时长兜底: 已取到的批次已流式落盘, 这里只收尾, 不丢进度。
                # 剩余日期留给下轮 (游标 stop 在最后一个真落盘日)。
                logger.warning(
                    f"{self.table_name}: 单表时长上限 {_cap:.0f}s 触发, "
                    f"停在 {d} ({i + 1}/{len(dates)} 天, 落盘 {written_days} 天), 余量留给下轮"
                )
                self._truncated = True
                break
        summary = ""
        if errs:
            detail = ", ".join(f"{k} x{v}" for k, v in sorted(errs.items(), key=lambda kv: -kv[1]))
            summary = f"{sum(errs.values())}/{len(dates)} 天接口报错: {detail}"
        if not all_dfs and not pending:
            return None, summary or (
                f"接口全部返回空 ({empty}/{len(dates)} 天, 数据可能尚未发布)" if empty else "无日期需要下载"
            )
        if summary:
            summary += f"; 其余 {written_days + len(pending)} 天成功"
        logger.info(
            f"{self.table_name}: 取数完成 落盘 {written_days} 天 + 待写 {len(pending)} 天, "
            f"累计 {written_rows + sum(len(x) for x in pending):,} 行, "
            f"耗时 {time.monotonic() - started:.0f}s"
        )
        return pending, summary

    def _flush(self, dfs: list, days: list[str], rt: "SyncRuntime") -> int:
        """把一批 DataFrame 合并写入分区, 返回实际落盘天数。"""
        import pandas as pd
        merged = clean_df(pd.concat(dfs, ignore_index=True))
        wrote = self.store.merge(merged, date_col=self.date_col, name=self.spec.name)
        # 游标推进同样只跨过真落盘的日子: days 里失败的/上游未出数的日子没有分区,
        # 无条件推进会让下轮 start=last+1 永久跳过它们 (见 advance_frontier)。
        if rt is not None and rt.meta is not None and days:
            frontier = advance_frontier(self.store, rt.meta.get_last_date(self.spec.name),
                                        days)
            if frontier is not None:
                rt.meta.update_last_date(self.spec.name, frontier)
        logger.info(f"{self.table_name}: 落盘 {wrote} 个分区 ({len(days)} 天请求)")
        return len(days)

    def _fetch_codes(self, codes: list[str], start: str, end: str,
                     rt: "SyncRuntime | None" = None):
        """按股票批量拉取 (财报类表: 每只一次请求, 带 start/end 窗口)。

        按股断点续传 (2026-11-12): kind=stock 在单表时长上限下必然多轮跑完
        (实测 balancesheet 每晚 261/5923 只, 游标被截断钉死, 连 30 夜啃同一
        批前 261 只)。截断时把 (窗口, 停在第几只) 记进 meta.bulk_ckpt; 下轮
        同窗口从断点续。数据落盘是 key 去重 merge (keep=last), 重叠无害;
        窗口变了 (游标推进) 检查点自动作废。

        并发 (2026-11-13 巡检): 单线程实测 4.5s/只 (含 sleep + 代理往返),
        5923 只/表 ≈ 7.4h, 而一轮预算只有 ~200s/表 —— 数学上永远追不上。
        改为按块并发 (默认 8 线程, ZER0SHARE_STOCK_WORKERS 可调), 块内保序,
        断点按块推进 (整块提交完才算完成)。块大小 = workers*4, 截断最多重做
        <32 只, merge 去重无害。实测收益: 4.5s -> ~0.6s/只。
        """
        all_dfs, errs, empty = [], {}, 0
        started = time.monotonic()
        meta = rt.meta if rt is not None else None
        resume_idx = 0
        if meta is not None:
            # t372-review: ckpt 键的 win_start 位优先用「轮次不变量锚」
            # (self._ckpt_anchor), 无锚时保持旧语义 (窗口起点原样)。
            # 增量窗口起点随游标每日漂移, 若直接拿它当键, 中断轮写的 ckpt
            # 在新一轮永远匹配不上 (断点续传失效); 锚 = 轮初游标/全史哨兵,
            # 同一轮 (含中断重跑) 稳定, 跨轮自动失效。
            ck = getattr(self, "_ckpt_anchor", None) or start
            resume_idx = meta.get_bulk_ckpt(self.table_name, ck, end)
            if resume_idx:
                logger.info(f"{self.table_name}: 按股续传 {start}~{end}, "
                            f"跳过前 {resume_idx} 只")
                codes = codes[resume_idx:]
        # t197-ii 股级冷却: 逐只 stock 表 0 行股票 N 天内不再重复请求 (full_stock
        # 全史周更要全量覆盖, 不启用)。0=env 关闭。
        cool_days = 0
        if meta is not None and self.kind == "stock":
            cool_days = int(os.environ.get("ZER0SHARE_STOCK_COOLDOWN_DAYS", "7"))
        cooled_set: set = set()
        cooled_until = ""
        if cool_days > 0 and meta is not None:
            cooled_set = meta.cooled_codes(self.table_name, end)
            cooled_in_scope = cooled_set & set(codes)
            if cooled_in_scope:
                logger.info(f"{self.table_name}: 冷却中 {len(cooled_in_scope)} 只"
                            f" (≤{cool_days}d 前查过且 0 行), 跳过不耗请求")
            from datetime import date as _date, timedelta as _td
            cooled_until = (_date.today() + _td(days=cool_days)).strftime("%Y%m%d")
        total_codes = len(codes)
        workers = max(1, int(os.environ.get("ZER0SHARE_STOCK_WORKERS", "6")))
        chunk = max(workers, workers * 4)
        _sleep = self.sleep

        def fetch_one(code: str):
            # per-request 节流仍保留 (并发摊薄后等效 QPS = workers/sleep);
            # rate_limited / pool_exhausted 是本仓库最常见形态, 单次失败不应
            # 让该股永久缺失 -> 原地退避重试 2 次。
            if code in cooled_set:
                return None, "cooled"  # t197-ii: 冷却中 (近期查过且 0 行), 不发请求
            if self.kind == "full_stock":
                if self._windowed:
                    # t372 增量模式: 逐股请求带 end_date 窗口 (参数形态同
                    # kind="stock"), 每股返回从全史降到 ≤2 期, 翻页 5-10 → 1-2 次。
                    params = {"ts_code": code,
                              "start_date": self._win_start,
                              "end_date": self._win_end, **self.extra_params}
                else:
                    # 全史模式: 不传日期窗口 (t210: 公告日新行挂旧报告期,
                    # 只有全史 upsert 能覆盖); 上游忽略 period 参数。
                    params = {"ts_code": code, **self.extra_params}
            else:
                params = {"ts_code": code, "start_date": start, "end_date": end,
                          **self.extra_params}
            df, err = None, None
            for attempt in range(3):
                df, err = _fetch_paged(self._pro, self.api_name, params,
                                       page_size=self.page_size, paginate=self.paginate, sleep=0)
                if err is None:
                    break
                msg = str(err)
                if "rate_limited" in msg or "pool_exhausted" in msg:
                    time.sleep((attempt + 1) * 2.0)
                    continue
                break        # 参数类错误重试无意义
            if _sleep:
                time.sleep(_sleep)
            return df, err

        from concurrent.futures import ThreadPoolExecutor
        done_n = 0          # codes[:done_n] 已收结果 (严格有序, 断点即此处)
        truncated = False
        skip_n = 0
        cool_pending: list = []
        uncool_pending: list = []
        with ThreadPoolExecutor(max_workers=workers) as pool:
            while done_n < total_codes and not truncated:
                batch = codes[done_n:done_n + chunk]
                for code, (df, err) in zip(batch, pool.map(fetch_one, batch)):
                    _cap = effective_cap()
                    if _cap > 0 and time.monotonic() - started >= _cap:
                        # 逐只表最容易失控: top10_floatholders 实测 5921 只 × 2.5s
                        # ≈ 4h, 只跑到 3050 只就把整轮 sync 拉到 35h 并占死
                        # DuckDB 锁。已取到的行照常落盘 (不丢), 游标不推进 ->
                        # 下轮同窗口重来。检查放在**计数之前**, 断点 = 真正已收
                        # 结果的只数, 不会把没跑的算进去。
                        logger.warning(
                            f"{self.table_name}: 单表时长上限 {_cap:.0f}s 触发, "
                            f"停在 {done_n}/{total_codes} 只 "
                            f"(已取 {sum(len(x) for x in all_dfs):,} 行), "
                            f"游标不推进, 余量留给下轮"
                        )
                        self._truncated = True
                        truncated = True
                        # 断点写回 (2026-11-13 巡检): 读侧 get_bulk_ckpt 一直在用,
                        # 但写侧 set_bulk_ckpt **从未被调用** —— 检查点永远是 0,
                        # 每轮都从第 1 只重新啃, 财报五表/weekly/monthly 实际永久
                        # 卡在头部几十只 (实测 weekly 20261106 只有 132/5923 只)。
                        if meta is not None:
                            ck = getattr(self, "_ckpt_anchor", None) or start
                            meta.set_bulk_ckpt(self.table_name, ck, end,
                                               resume_idx + done_n)
                        break
                    if err == "cooled":
                        skip_n += 1
                    elif err is not None:
                        errs[_err_key(err)] = errs.get(_err_key(err), 0) + 1
                    elif df is not None and len(df) > 0:
                        all_dfs.append(df)
                        uncool_pending.append(code)   # 有新行: 披露季保持活跃
                    else:
                        empty += 1
                        cool_pending.append(code)     # 0 行: 进冷却
                    done_n += 1
                if cool_days > 0 and meta is not None and (cool_pending or uncool_pending):
                    # 每 chunk 落一次冷却状态: 截断轮已扫部分同样生效
                    meta.set_cool(self.table_name, cool_pending, cooled_until)
                    meta.uncool(self.table_name, uncool_pending)
                    cool_pending.clear()
                    uncool_pending.clear()
                if done_n and (done_n % (PROGRESS_INTERVAL * 2) < chunk
                               or done_n == total_codes):
                    total_rows = sum(len(x) for x in all_dfs)
                    logger.info(
                        f"{self.table_name}: {done_n}/{total_codes} 只 "
                        f"({total_rows:,} rows, "
                        f"elapsed={time.monotonic() - started:.0f}s)"
                    )
        codes = codes[:done_n] if self._truncated else codes
        self._done_codes = done_n
        summary = ""
        if errs:
            detail = ", ".join(f"{k} x{v}" for k, v in sorted(errs.items(), key=lambda kv: -kv[1]))
            summary = f"{sum(errs.values())}/{len(codes)} 只接口报错: {detail}"
        if not all_dfs:
            return None, summary or (
                f"接口全部返回空 ({empty}/{len(codes)} 只)" if empty else "无股票需要下载"
            )
        if summary:
            summary += f"; 其余 {len(codes) - sum(errs.values())} 只成功"
        logger.info(
            f"{self.table_name}: 取数完成 {len(all_dfs)}/{len(codes)} 只 "
            f"{sum(len(x) for x in all_dfs):,} 行"
            + (f" (冷却跳过 {skip_n} 只)" if skip_n else "")
            + f", 耗时 {time.monotonic() - started:.0f}s"
        )
        return pd.concat(all_dfs, ignore_index=True), summary

    def _fetch_quarters(self, quarters: list[str]):
        all_dfs, errs = [], {}
        for q in quarters:
            df, err = _fetch_paged(self._pro, self.api_name, {"period": q, **self.extra_params},
            page_size=self.page_size, paginate=self.paginate, sleep=self.sleep)
            if err is not None:
                errs[_err_key(err)] = errs.get(_err_key(err), 0) + 1
            elif df is not None and len(df) > 0:
                all_dfs.append(df)
            time.sleep(self.sleep)
        if not all_dfs:
            detail = ", ".join(f"{k} x{v}" for k, v in errs.items())
            return None, f"季度接口全部返回空: {detail}" if detail else "无季度需要下载"
        return pd.concat(all_dfs, ignore_index=True), ""

    # ---- period: 按报告期拉全市场 (财报类) ------------------------------
    def _fetch_periods(self, periods: list[str]):
        """period=YYYYMMDD 一次拉全市场该报告期 (不翻页)。

        与 _fetch_quarters 的区别只在语义: quarter 用窗口内的季末; period 用
        「最近 N 个已到期的报告期」(见 _period_list), 因为财报在报告期结束后
        1~2 个月才陆续披露, 窗口 [last+1, today] 里根本没有季末, 按季末拉会
        永远空跑 (原实现对 stock 类不适用同一逻辑, 这正是不换引擎不行的地方)。

        不翻页 (2026-11-15 实测): 该端点传 limit/offset 立即 `[upstream_pool_exhausted]`,
        不传则整期一次返回且**不受 5000 行上限约束** (fina_indicator period=20260930
        实测 6,701 行 > 5000)。所以这里 paginate=False, 行数照实打日志。
        """
        all_dfs, errs = [], {}
        for p in periods:
            df, err = _fetch_paged(self._pro, self.api_name, {"period": p, **self.extra_params},
                                   paginate=False, sleep=self.sleep)
            if err is not None:
                errs[_err_key(err)] = errs.get(_err_key(err), 0) + 1
            elif df is not None and len(df) > 0:
                all_dfs.append(df)
                logger.info(f"{self.table_name}: period={p} 返回 {len(df):,} 行")
            time.sleep(self.sleep)
        if not all_dfs:
            detail = ", ".join(f"{k} x{v}" for k, v in errs.items())
            return None, f"报告期接口全部返回空: {detail}" if detail else "无报告期需要下载"
        if errs:
            detail = ", ".join(f"{k} x{v}" for k, v in errs.items())
            return pd.concat(all_dfs, ignore_index=True), detail
        return pd.concat(all_dfs, ignore_index=True), ""

    # ---- window: 一次请求拿整段时间窗 (无交易日维度的公告类接口) -------
    def _run_window(self, rt: SyncRuntime, start_date: str | None,
                    end_date: str | None) -> None:
        """窗口取数 (repurchase / shibor 这类只认 start_date~end_date 的接口)。

        两处硬约束 (2026-11-15 实测):
          1. 单请求区间有上限 —— 上游返 `[date_range_too_large] 历史区间超过单次
             安全范围`。实测 shibor 365 天 OK / 730 天被拒, 故按 WINDOW_CHUNK_DAYS
             分段请求。原实现一次请求整段, 只要"上次游标"因为别的原因停在很久
             以前, 就永久报错 (shibor 就因此静默停在 20261102)。
          2. 必须推进游标。原实现 `_flush([df], [], rt)` 传空 days, 游标永不前进:
             repurchase 游标因此钉在 20261028 而磁盘已到 20261113, 每晚重拉整段;
             shibor 停在 20261102 后每晚重下 9 天, 一直是 invalid_params。
        窗口接口"成功应答"即代表该区间已被上游权威回答, 故成功(含返回空)即把
        游标推到 end; 异常则不动, 下轮重试。
        """
        started = time.monotonic()
        last = rt.meta.get_last_date(self.spec.name)
        start = start_date or (dateutil.add_days(last, 1) if last is not None else self.spec.first_date)
        end = end_date or rt.calendar.today()
        if start > end:
            logger.info(f"{self.table_name}: 已是最新 (last={last})")
            return
        dfs = []
        win_start = start
        n_windows = 0
        while win_start <= end:
            win_end = min(dateutil.add_days(win_start, WINDOW_CHUNK_DAYS - 1), end)
            n_windows += 1
            params = {"start_date": win_start, "end_date": win_end, **self.extra_params}
            logger.info(f"{self.table_name}: 窗口取数 {win_start}~{win_end}")
            try:
                df = getattr(self._pro, self.api_name)(**params)
            except Exception as exc:  # noqa: BLE001
                # 整段失败: 已取到的分段先落盘, 游标停在最后一个成功分段末尾
                logger.error(f"{self.table_name}: {win_start}~{win_end} 接口报错 "
                             f"{type(exc).__name__}: {exc}")
                if dfs:
                    self._flush(dfs, [], rt)
                    rt.meta.update_last_date(
                        self.spec.name,
                        dateutil.add_days(win_start, -1))
                return
            if df is not None and len(df) > 0:
                dfs.append(df)
            win_start = dateutil.add_days(win_end, 1)
        if dfs:
            self._flush(dfs, [], rt)
        else:
            logger.info(f"{self.table_name}: {start}~{end} 无数据")
        # 上游已权威回答整个区间 -> 游标推进到"磁盘真值"为止 (窗口接口没有逐日缺口
        # 概念, 但 end 常含上游未出数的日子: 直接推到 end 会让 reconcile_cursor 每轮
        # 都报一次'游标越过磁盘 max'然后回退, 白噪声)。取 min(end, 磁盘 max)。
        disk_max = max(
            (p.name.split("=", 1)[1] for p in self.store._dir.glob("date=*")),
            default=None,
        )
        new_cursor = min(end, disk_max) if disk_max else last
        if new_cursor and (last is None or new_cursor > last):
            rt.meta.update_last_date(self.spec.name, new_cursor)
        logger.info(
            f"{self.table_name}: done {sum(len(x) for x in dfs):,} 行 "
            f"({n_windows} 段), 游标 {last} -> {new_cursor}, "
            f"{time.monotonic() - started:.0f}s"
        )

    # ---- run -------------------------------------------------------------
    def run(self, rt: SyncRuntime, start_date: str | None = None,
            end_date: str | None = None) -> None:
        started = time.monotonic()
        if self.kind == "snapshot":
            self._run_snapshot(rt)
            return
        if self.kind == "window":
            self._run_window(rt, start_date, end_date)
            return

        store = self.store

        if start_date is None:
            last = rt.meta.get_last_date(self.spec.name)
            last = reconcile_cursor(store, last)
            start = dateutil.add_days(last, 1) if last is not None else self.spec.first_date
            end = rt.calendar.today()
            if start > end:
                logger.info(f"{self.spec.name}: 已是最新 (last={last})")
                return
        else:
            start, end = start_date, end_date or rt.calendar.today()
            if start > end:
                raise ValueError(f"start_date {start} is after end_date {end}")

        # 零进度判据的锚点 (2026-11-15): 取数前后游标若原地未动 + 整轮无产出,
        # 说明这一轮一个字都没推进 (shibor 就这样静默停更 9 个交易日)。
        cursor_before_early = rt.meta.get_last_date(self.spec.name)
        # 本轮实际待补的日期 (仅 kind=date 会填), 供"cadence 发布延迟"判据用
        pending: list[str] = []

        if self.kind == "date":
            days = self._cadence_days(start, end, rt)
            if not days:
                logger.info(f"{self.spec.name}: {start}~{end} 无交易日")
                return
            # 只补缺口: 已存在分区跳过 (重跑幂等, 不重复请求)。
            # query_col ≠ date_col 时该跳过逻辑失效 (t210): 待查的是公告日,
            # store.exists 查的是报告期分区 —— ann_date 撞上期末 (如 20261231)
            # 会把当天公告静默跳过。此模式窗口只有几十天、一天一请求, 直接全拉。
            if self.query_col != self.date_col:
                todo = list(days)
            else:
                todo = [d for d in days if not store.exists(d)]
            if self.heal_thin:
                # 残页分区自愈 (2026-11-14): 早期版本按股逐只拉 weekly/monthly 时
                # 每个分区只落了头部几十~几百只 (实测 20261030/20261106 各 206 行,
                # 20261113 122 行, 真值 5650), 而 store.exists() 让它们从此永久
                # 跳过 —— 数据冻结且零告警。已存在但行数远低于同表中位数的分区
                # 必须重拉。
                thin = _thin_partitions(store, days, self.spec.name)
                if thin:
                    logger.warning(
                        f"{self.spec.name}: {len(thin)} 个已落盘分区截面代码数远低于同代表, "
                        f"重拉覆盖: {thin[:5]}{'...' if len(thin) > 5 else ''}"
                    )
                    todo = sorted(set(todo) | set(thin))
            if not todo:
                logger.info(f"{self.spec.name}: {start}~{end} 分区已齐全 ({len(days)} 天)")
                return
            pending = list(todo)
            logger.info(f"{self.spec.name}: {start}~{end} 需补 {len(todo)}/{len(days)} 天")
            df, err = self._fetch_dates(todo, rt=rt)
        elif self.kind in ("stock", "full_stock"):
            codes = self.codes
            if not codes:
                logger.info(f"{self.spec.name}: 无股票代码可拉取")
                return
            # t372-review: ckpt 键 = (轮次不变量锚, end)。锚必须在一轮内
            # (含 SIGTERM 中断后重跑) 稳定、跨轮自动失效:
            #   full_stock 全史轮锚 = "19900101" 哨兵 (窗口不随游标漂移);
            #   full_stock 增量轮锚 = 轮初游标 cursor_before_early (成功轮
            #     游标 bump 后, 下一轮锚随之变 → 旧 ckpt 自动失效, 不会继承
            #     陈旧 pos 破坏性跳过股票);
            #   kind=stock 保持旧语义 (锚=None → 用窗口起点, 游标截断轮
            #     不推进所以键稳定, t214/test_table_time_cap 回归不变)。
            # 增量窗口 win_start = 游标-400d 逐日漂移, 绝不能当锚 —— 否则
            # 中断轮的 ckpt 在新一轮永远匹配不上, 断点续传形同虚设。
            #
            # t372: full_stock 增量模式 —— 默认逐股带窗口取数, 全史降级为
            # 兜底通道: 距上次全史超过 FULL_SCAN_INTERVAL_DAYS (或从未全史)
            # 自动升级; sync --full-scan 强制。
            self._windowed = False
            self._full_scan = True
            self._ckpt_anchor = None
            if self.incr_mode and start_date is None:
                today = rt.calendar.today()
                force_full = FULL_SCAN_FORCE or start_date is not None
                last_full = None
                if rt.meta is not None:
                    try:
                        last_full = rt.meta.get_full_scan(self.spec.name)
                    except Exception:  # noqa: BLE001 — 旧库无 full_scan_meta
                        last_full = None
                if not force_full and not should_full_scan(last_full, today):
                    self._windowed = True
                    self._full_scan = False
                    last = rt.meta.get_last_date(self.spec.name)
                    self._win_start, self._win_end = incr_window(last, today)
            if self.kind == "full_stock":
                # 锚必须是 YYYYMMDD 日期形态 (storage._parse 兼容); 首轮游标
                # 为空时用 spec.first_date 兜底, 保证锚恒非空、跨轮可比。
                self._ckpt_anchor = ("19900101" if self._full_scan
                                     else (cursor_before_early
                                           or self.spec.first_date))
            if self._windowed:
                win = (self._win_start, end)
                logger.info(f"{self.spec.name}: 增量窗口 "
                            f"{self._win_start}~{self._win_end} 需拉 {len(codes)} 只")
            else:
                win = ("19900101", end) if self.kind == "full_stock" else (start, end)
                if self.incr_mode:
                    why = ("--full-scan 强制" if FULL_SCAN_FORCE else "全史兜底到期")
                    logger.info(f"{self.spec.name}: {why}, 本轮全史 "
                                f"{win[0]}~{win[1]} 需拉 {len(codes)} 只")
                else:
                    logger.info(f"{self.spec.name}: {win[0]}~{win[1]} 需拉 {len(codes)} 只")
            df, err = self._fetch_codes(codes, win[0], win[1], rt=rt)
        elif self.kind == "period":
            # 财报类: 按报告期拉全市场 (见 _fetch_periods)。
            # 自动模式只回看最近 N 期 (披露期内的当期 + 上期修订); 显式
            # --start-date 回补时按窗口内季末全量扫, 但自动模式上限 AUTO_FIN_PERIODS
            # 期, 防止陈旧游标把一轮拖成全历史。
            if start_date is None:
                periods = recent_periods(end, FIN_PERIODS_LOOKBACK)
                if len(periods) > AUTO_FIN_PERIODS:
                    periods = periods[-AUTO_FIN_PERIODS:]
            else:
                periods = quarter_ends(start, end) or recent_periods(end, FIN_PERIODS_LOOKBACK)
            if not periods:
                logger.info(f"{self.spec.name}: {start}~{end} 无报告期")
                return
            logger.info(f"{self.spec.name}: {start}~{end} 需拉 {len(periods)} 个报告期 "
                        f"{periods[0]}~{periods[-1]}")
            df, err = self._fetch_periods(periods)
        else:  # quarter
            qs = quarter_ends(start, end)
            if not qs:
                logger.info(f"{self.spec.name}: {start}~{end} 无季末")
                return
            logger.info(f"{self.spec.name}: {start}~{end} 需拉 {len(qs)} 个季度 {qs[0]}~{qs[-1]}")
            df, err = self._fetch_quarters(qs)

        if df is None or (hasattr(df, "__len__") and len(df) == 0):
            # t372: 增量窗口轮 0 行 = 窗口内无新披露 (驻留), 不是零进度故障。
            # 增量窗口 [cursor-400d, today] 按构造总含季末, 走不到下面的
            # quarter_ends 驻留判据; 且窗口按 end_date(报告期) 过滤, 游标
            # 推到 today 会越过未落盘报告期 (t210 教训)。钳到 win_start-1:
            # 下轮窗口起点最多退到 2×lookback, 修订覆盖只增不减。
            if (self._windowed and not self._truncated):
                rt.meta.clear_zero_progress(self.spec.name)
                rt.meta.clear_bulk_ckpt(self.spec.name)
                last = rt.meta.get_last_date(self.spec.name)
                clamp = dateutil.add_days(self._win_start, -1)
                if last is None or clamp > last:
                    rt.meta.update_last_date(self.spec.name, clamp)
                logger.info(
                    f"{self.spec.name}: 增量窗口 {self._win_start}~"
                    f"{self._win_end} 无新行 — 视为披露驻留, 游标钳至 {clamp}"
                )
                return
            # 财报披露季驻留 (2026-12-13): income/balancesheet/cashflow 是
            # kind=stock + date_col=end_date —— 逐只窗口 start~end 过滤的是
            # **报告期**, 非披露季窗口内没有新报告期, 整轮 0 行是正常驻留,
            # 不是零进度故障 (实测 12-13 全量重拉 1373 只, 上游最新报告期
            # 仍是 20260930)。不降噪的话每年 11 月~次年 1 月每晚假告警。
            # 判据: 窗口内无季末 ⇒ 不可能有新报告期 ⇒ 清计数、游标钳到窗口
            # 起点-1 (下轮窗口仍从当期季末起, 不越过任何未落盘报告期)。
            if (self.kind in ("stock", "full_stock")
                    and self.date_col == "end_date"
                    and not quarter_ends(start, end)):
                rt.meta.clear_zero_progress(self.spec.name)
                if not self._truncated:
                    rt.meta.clear_bulk_ckpt(self.spec.name)
                last = rt.meta.get_last_date(self.spec.name)
                clamp = dateutil.add_days(start, -1)
                if last is None or clamp > last:
                    rt.meta.update_last_date(self.spec.name, clamp)
                logger.info(
                    f"{self.spec.name}: 窗口 {start}~{end} 内无季末, 上游不可能有"
                    f"新报告期 — 视为披露驻留, 不计零进度 (游标钳至 {clamp})"
                )
                return
            if self._awaiting_upstream_publish(pending, end):
                # 宽限窗口内零产出 = 上游还没发布 (weekly/monthly 的周五、月末)。
                # 放在 WARNING/notifier 之前: 既有 cadence 节奏, 不该每周期推一条假告警。
                logger.info(
                    f"{self.spec.name}: 待补 {pending[-1]} 尚未发布 "
                    f"(今日 {end}, 宽限 {CADENCE_PUBLISH_GRACE_DAYS} 天内) — "
                    f"不计失败, 下轮重试"
                )
                rt.meta.clear_zero_progress(self.spec.name)
                return
            msg = f"{self.spec.name} 无新数据: {err}"
            logger.warning(msg)
            rt.notifier.send(msg)
            # 全量扫完但零产出必须清 ckpt (t214): 这条早退是三条代码扫描
            # 出口里唯一不经过 clear_bulk_ckpt 的 —— 0 行代码簇会把续扫点
            # 永久钉死, 每轮跳过的头部代码再也看不到新公告 (fina_indicator
            # 11-19 卡 5545/5924, 连续 12 轮零进度)。整表扫完 = 本窗口已
            # 权威覆盖, 清零下轮从头扫; 截断轮保留 ckpt 语义不变。
            if self.kind in ("stock", "full_stock") and not self._truncated:
                rt.meta.clear_bulk_ckpt(self.spec.name)
            # 零进度告警 (2026-11-15): 这条早退分支是 BatchSyncJob 唯一的"整轮零
            # 产出"出口, 却一直只打一行 WARNING 就返回。缺陷实证: shibor 从
            # 20261102 起每晚走这里 (只 `shibor 无新数据: 9/9 天接口报错:
            # invalid_params x7`), 游标不动、连续 9 个交易日零落盘, 没有任何
            # ERROR, 无人发现。DailySyncJob 侧 t189 已加同款判据, 这里补齐对等
            # 覆盖: 游标原地不动 + 仍报错 = 连续零进度, 记 streak 并升 ERROR。
            if cursor_before_early is not None and \
                    rt.meta.get_last_date(self.spec.name) == cursor_before_early:
                streak = rt.meta.bump_zero_progress(self.spec.name)
                logger.error(
                    f"{self.spec.name}: 本轮零进度 (游标停在 {cursor_before_early}, "
                    f"取数整轮无产出) — 第 {streak} 轮连续零进度。上游对该区间恒定"
                    f"失败/返回空, 或取数参数配错 (参数名/kind 与接口不符)。"
                )
                rt.notifier.send(
                    f"⚠️ {self.spec.name} 连续 {streak} 轮零进度\n"
                    f"游标停在 {cursor_before_early}, 区间 {start}~{end}\n"
                    f"近因: {err}"
                )
            else:
                rt.meta.clear_zero_progress(self.spec.name)
            # 瞬时类 (池拥塞/网络) 冒泡上去, 让 sync_runner 的表级重试接住
            # (2026-11-15): 否则一轮 4 张财报全被池拥塞打空, 整晚零产出而
            # 重试机制根本没被触发 —— 早退分支吞掉了异常。
            if err and any(k in str(err).lower() for k in
                           ("upstream_pool_exhausted", "rate_limited", "timed out")):
                raise RuntimeError(f"{self.spec.name} 本轮取数遇上游拥塞: {str(err)[:120]}")
            return
        rt.meta.clear_zero_progress(self.spec.name)

        if not isinstance(df, pd.DataFrame):
            # _fetch_dates 返回的是最后一批未落盘的 DataFrame 列表
            df = clean_df(pd.concat(df, ignore_index=True))
        else:
            df = clean_df(df)
        wrote = store.merge(df, date_col=self.date_col, name=self.spec.name)
        # 游标只跨过真落盘的日子 (同 _flush): end 常包含上游未出数/取数失败的日子。
        # 单表时长上限触发时**绝不推进**: kind=stock 的行集并不覆盖到 end,
        # 推进游标会让剩余股票永久跳过 (与 2026-11-03 那个"游标越过空洞"同款)。
        if self._truncated:
            logger.info(f"{self.spec.name}: 本轮截断, 游标保持 "
                        f"{rt.meta.get_last_date(self.spec.name)} 不动")
        else:
            if self.kind in ("stock", "full_stock"):
                rt.meta.clear_bulk_ckpt(self.spec.name)
            if self.kind == "period":
                # 按报告期拉是「截至今日的披露状态」快照, 游标语义就是今天;
                # advance_frontier 找的是 end 这一天的分区 (period 表只有季末
                # 分区), 硬套会让游标永远原地 -> 每轮重复拉。
                rt.meta.update_last_date(self.spec.name, end)
            else:
                frontier = advance_frontier(store, rt.meta.get_last_date(self.spec.name),
                                            self._cadence_days(start, end, rt)
                                            if self.kind == "date" else [end])
                if frontier is not None:
                    rt.meta.update_last_date(self.spec.name, frontier)
            # t372: 全史轮成功收尾 → 记 full_scan_meta (下次增量判据的锚)。
            # 只在真正跑过全史的增量表上写; 非增量表不碰新表。
            if (self.incr_mode and getattr(self, "_full_scan", False)
                    and rt.meta is not None):
                try:
                    rt.meta.set_full_scan(self.spec.name, rt.calendar.today())
                except Exception as exc:  # noqa: BLE001 — 记账失败不毁同步
                    logger.warning(f"{self.spec.name}: full_scan 记账失败 {exc}")
        elapsed = time.monotonic() - started
        msg = (f"{self.spec.name} 同步完成\n"
               f"日期：{start} ~ {end}\n"
               f"写入 {wrote} 个分区｜耗时 {elapsed:.0f}s")
        if err:
            msg += f"\n⚠️ {err}"
        logger.info(f"{self.spec.name}: done {wrote} 分区, {elapsed:.0f}s")
        if self._truncated:
            # 超时截断不是失败也不是"已完成", 必须让调用方看见, 否则下一轮
            # 会被当成正常结束 (报告里 done 而无提示)。
            msg += "\n⏱️ 单表时长上限触发, 未跑完的日期留给下轮"
        rt.notifier.send(msg)

    def _trading_days(self, start: str, end: str, rt: SyncRuntime) -> list[str]:
        if self._trading_days_from is not None:
            return self._trading_days_from(start, end)
        cal = rt.calendar
        if hasattr(cal, "get_trading_days"):
            try:
                return cal.get_trading_days("SSE", start, end)
            except Exception:
                pass
        return _bday_range(start, end)

    def _awaiting_upstream_publish(self, pending: list[str], end: str) -> bool:
        """cadence 表的零产出是否只是"上游还没发布" (而非故障)。

        判据: 有 cadence、有待补日期, 且**最早的**待补日期距今不超过
        CADENCE_PUBLISH_GRACE_DAYS 天。取最早而非最晚, 是为了不掩盖真正
        卡住的旧缺口 —— 只补本周五/本月末时才允许按"未发布"放行。
        """
        if not self.cadence or not pending:
            return False
        return dateutil.add_days(min(pending), CADENCE_PUBLISH_GRACE_DAYS) >= end

    def _cadence_days(self, start: str, end: str, rt: SyncRuntime) -> list[str]:
        """本表实际有数据的日期清单: 有 cadence 就收敛成周末/月末。

        收敛时把窗口向后延 45 天再算, 只保留**周期已结束**的日子: 否则当 end 落在
        周/月中时, 收敛会把「窗口最后那个交易日」误当周期末 (实测 monthly
        start=20261031 end=20261114 生成 20261113, 上游返 0 行)。完整周期的
        末日在延后窗口里一定会被下一个周期末顶替, 因此「收敛结果里排在最后、
        且 <= end 的那个」就是未完成的周期, 丢掉。
        """
        if not self.cadence:
            return self._trading_days(start, end, rt)
        wide_end = dateutil.add_days(end, 45)
        closed = _collapse_cadence(self._trading_days(start, wide_end, rt), self.cadence)
        out = [d for d in closed if d <= end]
        # 最后一个 <= end 的日子: 若它仍是收敛序列的末位, 说明窗口内没有更晚的
        # 周期末 -> 该周期尚未走完, 上游不会有数据。
        if out and closed[-1] == out[-1]:
            out = out[:-1]
        return out

    def _run_snapshot(self, rt: SyncRuntime) -> None:
        """一次性接口 (无日期维度): 直接覆盖写单文件。"""
        store = SnapshotStore(self.store._dir / "data.parquet")
        df, err = _call_with_retry(lambda: getattr(self._pro, self.api_name)(**self.extra_params))
        if err is not None:
            msg = f"{self.spec.name} 同步失败: {err}"
            logger.error(msg)
            rt.notifier.send(msg)
            raise err
        if df is None or len(df) == 0:
            logger.info(f"{self.spec.name}: 接口返回空, 保留原文件")
            return
        store.write(clean_df(df))
        logger.info(f"{self.spec.name}: 快照写入 {len(df):,} 行")
        rt.notifier.send(f"{self.spec.name} 快照同步完成\n写入 {len(df):,} 条记录")


def _bday_range(start: str, end: str) -> list[str]:
    """交易日历不可用时的退路: pandas 工作日近似。"""
    return [d.strftime("%Y%m%d") for d in pd.bdate_range(start, end)]


def _collapse_cadence(days: list[str], cadence: str) -> list[str]:
    """把连续交易日收敛成周末 / 月末。

    weekly / monthly 接口**支持 trade_date** (实测 20261113 一次返 5652 行 / 20s),
    但只在「该周期最后一个交易日」有数据 —— 传周中/月中日期返 0 行 (实测
    weekly trade_date=20261111 返 0, 20210514 返 4377)。这是 2026-10 那次探针
    得出「weekly 不支持 trade_date」结论的直接原因: 探针用的是 20260101 (周四)。

    收敛规则按交易日历 (不是自然日): 同一 ISO 周里最后一个交易日, 同一自然月里
    最后一个交易日。历史分区名逐条核对过 (weekly 856 个分区 / monthly 201 个
    分区全部落在收敛集内, 无一例外), 所以收敛不会造出上游拿不到数据的日子。
    """
    if not days:
        return []
    parsed = [(d, dt.date(int(d[:4]), int(d[4:6]), int(d[6:8]))) for d in days]
    out: list[str] = []
    if cadence == "week":
        keyfn = lambda dd: dd.isocalendar()[:2]  # noqa: E731
    elif cadence == "month":
        keyfn = lambda dd: (dd.year, dd.month)  # noqa: E731
    else:
        raise ValueError(f"未知 cadence: {cadence!r} (只支持 week/month)")
    prev_key = None
    prev_day = ""
    for d, dd in parsed:
        key = keyfn(dd)
        if prev_key is not None and key != prev_key:
            out.append(prev_day)
        prev_key, prev_day = key, d
    if prev_day:
        out.append(prev_day)
    return out


# 分区「偏薄」判定: 该分区 distinct 代码数 / 参照分区代码数 < 该比例即视为残缺。
# 口径与 t115 残页守卫 (TRUNC_MIN_COVERAGE) 一致 —— 但那是**写入时**拦截, 拦不住
# 已经落盘的残缺分区 (store.exists() 让它们永久跳过)。
THIN_PARTITION_RATIO = float(os.environ.get("ZER0SHARE_THIN_RATIO", "0.90"))
THIN_REF_FLOOR = 500       # 参照代码数太低 (早年/稀疏表) 时不判
THIN_REF_LOOKBACK = 5


def _thin_partitions(store: DailyPartitionStore, days: list[str], name: str) -> list[str]:
    """在 days 范围内找出「已存在但截面代码数远少于同代表」的分区。

    判据用 **distinct 代码数** 而非行数: weekly/monthly 一行一只股票, 两者等价,
    但代码数能直接沿用 t115 的 0.90 覆盖口径 (行数口径要另定中位数阈值, 且
    月线 20261030 实测 4074 行 / 真值 5654 行 = 0.72, 会躲过任何宽松的行数阈值)。

    参照取被检日**之前**最近 5 个分区里最大的代码数 (与 t115 同款时间局部性:
    回补早年时不能拿 2026 年横截面当参照)。
    """
    try:
        all_parts = store.partitions()
        existing = [d for d in days if d in set(all_parts)]
        if not existing:
            return []
        thin: list[str] = []
        for d in existing:
            prior = [p for p in all_parts if p < d][-THIN_REF_LOOKBACK:]
            ref = 0
            for p in prior:
                c = store.code_count(p)
                if c and c > ref:
                    ref = c
            if ref < THIN_REF_FLOOR:
                continue          # 冷启动 / 早年稀疏期: 不判
            cur = store.code_count(d)
            if cur is None:
                continue
            if cur < ref * THIN_PARTITION_RATIO:
                thin.append(d)
        return thin
    except Exception as exc:  # noqa: BLE001 — 自愈失败不能阻断正常同步
        logger.info(f"{name}: 薄分区体检跳过 ({type(exc).__name__}: {exc})")
        return []
