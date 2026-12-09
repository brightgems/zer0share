import tushare as ts
import pandas as pd
import requests
import tempfile
import time
from pathlib import Path
from loguru import logger

import zer0share.dateutil as dateutil

from zer0share.schema import (
    ADJ_FACTOR_COLS,
    BASIC_COLS,
    CI_MEMBER_COLS,
    DAILY_BASIC_COLS,
    DAILY_COLS,
    ETF_BASIC_COLS,
    ETF_INDEX_COLS,
    ETF_SHARE_SIZE_COLS,
    ETF_SH_CONS_COLS,
    FUND_ADJ_COLS,
    FUND_DAILY_COLS,
    FT_LIMIT_COLS,
    FUT_BASIC_COLS,
    FUT_DAILY_COLS,
    FUT_HOLDING_COLS,
    FUT_INDEX_DAILY_COLS,
    FUT_MAPPING_COLS,
    FUT_MONTHLY_COLS,
    FUT_SETTLE_COLS,
    FUT_WEEKLY_COLS,
    FUT_WEEKLY_DETAIL_COLS,
    FUT_WSR_COLS,
    INDEX_DAILY_COLS,
    IDX_ANNS_COLS,
    INDEX_WEIGHT_COLS,
    OPT_BASIC_COLS,
    OPT_DAILY_COLS,
    STOCK_ST_COLS,
    STK_HOLDERTRADE_COLS,
    STK_LIMIT_COLS,
    SUSPEND_D_COLS,
    SHARE_FLOAT_COLS,
    BLOCK_TRADE_COLS,
    MARGIN_COLS,
    SW_CLASSIFY_COLS,
    SW_DAILY_COLS,
    SW_MEMBER_COLS,
    TRADE_CAL_COLS,
)

__all__ = [
    "CI_MEMBER_COLS",
    "FUTURES_EXCHANGES",
    "FUT_INDEX_CODES",
    "FUT_BASIC_COLS",
    "FUT_DAILY_COLS",
    "FUT_HOLDING_COLS",
    "FUT_WSR_COLS",
    "FUT_SETTLE_COLS",
    "FUT_MAPPING_COLS",
    "FT_LIMIT_COLS",
    "FUT_WEEKLY_COLS",
    "FUT_MONTHLY_COLS",
    "FUT_INDEX_DAILY_COLS",
    "FUT_WEEKLY_DETAIL_COLS",
    "OPTIONS_EXCHANGES",
    "OPT_BASIC_COLS",
    "OPT_DAILY_COLS",
    "INDEX_DAILY_CODES",
    "TushareFetcher",
    "_select_columns_or_empty",

    "BLOCK_TRADE_COLS",
    "SHARE_FLOAT_COLS",
    "MARGIN_COLS",]

INDEX_DAILY_CODES = [
    "000001.SH",  # 上证指数
    "399001.SZ",  # 深证成指
    "000016.SH",  # 上证50
    "000300.SH",  # 沪深300
    "000905.SH",  # 中证500
    "000852.SH",  # 中证1000
    "000985.SH",  # 中证全指
    "399006.SZ",  # 创业板指
    "000688.SH",  # 科创50
    "399005.SZ",  # 中小板指
    "000922.SH",  # 中证红利
]

FUTURES_EXCHANGES = ["CZCE", "SHFE", "DCE", "CFFEX", "INE", "GFEX"]

FUT_INDEX_CODES = ["NHCI.NH", "NHAI.NH", "NHMI.NH"]

OPTIONS_EXCHANGES = ["SSE", "SZSE", "CFFEX", "DCE", "SHFE", "CZCE"]


_POOL_WAITS_S = (30, 60, 30)
MEMBER_ROUND_BUDGET_S = 420  # 成分循环单轮时间预算, 剩余靠 draft 跨轮续跑


def _pool_retry(fn, *, what, tries=3, waits=_POOL_WAITS_S):
    """单发取数 + pool 退避重试。

    pool_exhausted 是代理池的"伪 429" (2026-11-20 实测): 单发能过, 连续
    几发即挂, 30-60s 后额度回血 —— 与"该查询模式未开放"的恒定失败不同,
    必须逐发退避而不是整表推倒重来 (整表重试会把已成功的调用再烧一遍额度)。
    """
    last = None
    for i in range(tries):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            if "pool_exhausted" not in msg and "timed out" not in msg:
                raise
            last = e
            w = waits[min(i, len(waits) - 1)]
            logger.warning(f"{what} 上游池限流: {w}s 后单发重试 ({i + 1}/{tries})")
            time.sleep(w)
    assert last is not None
    raise last


class _MemberDraft:
    """行业成分抓取断点稿: 按 (l1_code, is_new) 键跨轮累计, 全量凑齐才清稿。

    index_member_all / ci_index_member 在主端点池配额极低 (2026-11-20 实测:
    首发能过, 循环几发即死), 单轮拉不完全量。每轮能啃多少啃多少, 进度落
    draft 文件, 次日/下轮重试续跑; 凑齐 expected 前 job 保持红着。
    """

    def __init__(self, path: Path, key_cols: tuple[str, ...] = ("l1_code", "is_new")):
        self._path = path
        self._key_cols = list(key_cols)
        self.frames: list[pd.DataFrame] = []
        self.done: set[tuple] = set()
        self._adds = 0
        if path.exists():
            try:
                old = pd.read_parquet(path)
                if not old.empty:
                    self.frames = [old]
                    self.done = {tuple(t)[: len(self._key_cols)] for t in old[self._key_cols].to_numpy()}
            except Exception as e:  # noqa: BLE001
                logger.warning(f"成员断点稿 {path} 读取失败: {e}, 从零开始")

    def prune(self, expected: set) -> None:
        """丢弃草稿里已不在 expected 键集的旧行 (行业分类版本调整)。"""
        if not self.frames:
            return
        df = pd.concat(self.frames, ignore_index=True)
        if df.empty:
            self.frames, self.done = [], set()
            return
        keep = pd.Series([k in expected for k in map(tuple, df[self._key_cols].to_numpy())], index=df.index)
        df = df[keep.to_numpy()]
        self.frames = [df] if not df.empty else []
        self.done = {tuple(t) for t in df[self._key_cols].drop_duplicates().to_numpy()} if not df.empty else set()

    def add(self, df: pd.DataFrame) -> None:
        self.frames.append(df)
        self.done |= {tuple(t) for t in df[self._key_cols].drop_duplicates().to_numpy()}
        self._adds += 1
        if self._adds % 5 == 0:  # 周期落盘: 被 timeout 截杀也不丢进度
            self.save()

    def add_empty(self, *key) -> None:
        """键确认返回空集 (上游本无该股/该行业成员) —— 记墓碑行入稿。
        否则空键永远进不了 done, 每天多轮重试同一空键永不收敛
        (2026-11-20: ci_member 卡 59/60, industry 卡 61/64 即是此因)。"""
        row = {c: v for c, v in zip(self._key_cols, key)}
        row["_draft_empty"] = True
        self.frames.append(pd.DataFrame([row]))
        self.done.add(tuple(key))
        self._adds += 1
        if self._adds % 5 == 0:
            self.save()

    def frame(self) -> pd.DataFrame:
        if not self.frames:
            return pd.DataFrame()
        df = pd.concat(self.frames, ignore_index=True)
        if "_draft_empty" in df.columns:
            df = df[df["_draft_empty"] != True].drop(columns=["_draft_empty"])  # noqa: E712
        return df

    def save(self) -> None:
        # 注意: 落盘必须含墓碑行 (frame() 会剔除它们), 用原始 concat
        if not self.frames:
            return
        df = pd.concat(self.frames, ignore_index=True)
        if df.empty:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(self._path)

    def clear(self) -> None:
        self.frames, self.done = [], set()
        if self._path.exists():
            self._path.unlink()


class TushareFetcher:
    SW_VERSIONS = ("SW2014", "SW2021")

    def __init__(self, token: str, http_url: str = ""):
        self._pro = ts.pro_api(token)
        if http_url:
            self._pro._DataApi__http_url = http_url

    def fetch_basic(self) -> pd.DataFrame:
        """拉取 stock_basic 全量。

        接口单次返回上限 5000 行, 而 A 股在市+退市+暂停+预上市合计已超过该上限
        (实测 offset=0 → 5000 行, offset=5000 → 917 行)。只取第一页会静默丢掉
        917 只股票, 且丢失的正是尾部的退市/暂停标的 —— 这些恰恰是回测里
        判断"曾上市"的关键。所以必须 offset 分页取全量。
        """
        logger.info("拉取 stock_basic (分页)")
        df = _fetch_with_field_split(
            lambda cols, offset=None, limit=None: self._pro.stock_basic(
                exchange="",
                list_status="L,D,P,G",
                fields=",".join(cols),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            ),
            BASIC_COLS, key_cols=["ts_code"],
        )
        if df is None or len(df) == 0:
            return _select_columns_or_empty(None, BASIC_COLS)
        # 分页边界可能因接口排序变动而重复, 按 ts_code 去重 (保留最后一条)
        if "ts_code" in df.columns:
            df = df.drop_duplicates(subset=["ts_code"], keep="last").reset_index(drop=True)
        logger.info(f"stock_basic 分页完成: {len(df)} 行")
        return _select_columns_or_empty(df, BASIC_COLS)

    def fetch_daily_kline(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取日线行情: {trade_date}")
        df = _fetch_paged(
            lambda offset=None, limit=None: self._pro.daily(
                trade_date=trade_date,
                fields=",".join(DAILY_COLS),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            )
        )
        return _select_columns_or_empty(df, DAILY_COLS)

    def fetch_adj_factor(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取复权因子: {trade_date}")
        df = _fetch_paged(
            lambda offset=None, limit=None: self._pro.adj_factor(
                trade_date=trade_date,
                fields=",".join(ADJ_FACTOR_COLS),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            )
        )
        return _select_columns_or_empty(df, ADJ_FACTOR_COLS)

    def fetch_daily_basic(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取每日指标: {trade_date}")
        df = _fetch_paged(
            lambda offset=None, limit=None: self._pro.daily_basic(
                ts_code="",
                trade_date=trade_date,
                fields=",".join(DAILY_BASIC_COLS),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            )
        )
        return _select_columns_or_empty(df, DAILY_BASIC_COLS)

    def fetch_stock_st(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取ST股票列表: {trade_date}")
        df = self._pro.stock_st(trade_date=trade_date, fields=",".join(STOCK_ST_COLS))
        return _select_columns_or_empty(df, STOCK_ST_COLS)

    def fetch_suspend_d(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取每日停复牌: {trade_date}")
        df = self._pro.suspend_d(
            trade_date=trade_date,
            suspend_type="S",
            fields=",".join(SUSPEND_D_COLS),
        )
        return _select_columns_or_empty(df, SUSPEND_D_COLS)

    def fetch_stk_limit(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取每日涨跌停价格: {trade_date}")
        df = self._pro.stk_limit(trade_date=trade_date, fields=",".join(STK_LIMIT_COLS))
        return _select_columns_or_empty(df, STK_LIMIT_COLS)

    def fetch_share_float(self, trade_date: str) -> pd.DataFrame:
        """拉取限售股解禁 (按解禁日期查)

        坑1 (2026-11-01 实测): 解禁高峰日真实行数可达 11,000+ (20250604 = 11,253),
        接口单次封顶 6000 —— 不走 offset 翻页会**静默截断** (本地 24 个分区正好
        卡在 6000, 无一超过; 而直连同一接口能拿到 11,253)。稀疏事件被截断 =
        事件研究样本缺失, 会系统性扭曲结论。改走 _fetch_paged。

        坑2 (2026-11-02 实测): 端点对 offset 有**硬上限 100,000**, 超过直接
        返回 `[local_validation] share_float offset must not exceed 100000`。
        整日翻页到不了 100k 以上的行数: 20240219 真值 102,489 行, 走到
        offset=100000 时最后一页仍满 -> 整日抛错, 该日永远补不上 (t92 133 天
        缺口里唯一补不上的非空日)。且整日翻页还会**重复投放**行 —— 同样 100k
        窗口里唯一整行只有 68,354。
        对策: ①带 max_offset 护栏, 到顶时抛 OffsetCapReached 而不是把上游
        validation 错误原样上抛; ②翻页结果按**整行**去重 (同 (ts_code,float_date,
        holder_name,float_share,share_type) 可以有仅 ann_date 不同的真实多行,
        所以不能按 5-key 去重); ③超限时按 ts_code 逐票翻页取全 (逐票不会触及
        100k 上限, 实测 688693/688548/688671 逐票行数与整日一致)。
        """
        logger.debug(f"拉取限售股解禁: {trade_date}")

        def fn(offset=None, limit=None):
            kw = {} if offset is None else {"offset": offset, "limit": limit}
            last: Exception | None = None
            for attempt in range(4):
                try:
                    return self._pro.share_float(
                        float_date=trade_date,
                        fields=",".join(SHARE_FLOAT_COLS),
                        **kw,
                    )
                except Exception as exc:
                    last = exc
                    if attempt < 3:
                        time.sleep(2 * (attempt + 1))
            raise last if last is not None else RuntimeError("share_float fetch failed")

        try:
            df = _fetch_paged(fn, page_size=6000, max_offset=100000)
            return _select_columns_or_empty(_dedup_rows(df), SHARE_FLOAT_COLS)
        except OffsetCapReached as exc:
            logger.warning(f"share_float {trade_date} 整日分页触及 offset 上限 ({exc}); "
                           "改按 ts_code 逐票翻页")
        df = self._fetch_share_float_per_ticker(trade_date)
        return _select_columns_or_empty(_dedup_rows(df), SHARE_FLOAT_COLS)

    def _fetch_share_float_per_ticker(self, trade_date: str) -> pd.DataFrame | None:
        """整日分页触顶时的回退: 先整日扫一遍拿 ts_code 集合, 再逐票翻页取全。

        整日扫只用于**发现 ticker**, 不参与结果 (它本身行数不全);
        逐票翻页按 (offset, limit) 严格推进, 每票行数有限 -> 不会触顶。
        """
        codes: set[str] = set()
        off = 0
        while off <= 100000:
            page = None
            for attempt in range(4):
                try:
                    page = self._pro.share_float(float_date=trade_date, limit=5000, offset=off)
                    break
                except Exception as exc:
                    if attempt == 3:
                        logger.warning(f"share_float {trade_date} 扫 ts_code off={off} 放弃: {str(exc)[:100]}")
                    else:
                        time.sleep(2 * (attempt + 1))
            if page is None:
                break
            n = len(page)
            if n:
                codes |= set(page["ts_code"].tolist())
            if n < 5000:
                break
            off += 5000
            time.sleep(0.05)
        if not codes:
            return None
        logger.info(f"share_float {trade_date}: 逐票回退覆盖 {len(codes)} 个 ts_code")
        parts = []
        for c in sorted(codes):
            off, rows = 0, []
            while off <= 100000:
                page = None
                for attempt in range(4):
                    try:
                        page = self._pro.share_float(
                            ts_code=c, float_date=trade_date, limit=5000, offset=off)
                        break
                    except Exception as exc:
                        # 上游会间歇报 [application_capacity] / 读超时 —— 逐票量小, 退避重试足够
                        if attempt == 3:
                            logger.warning(
                                f"share_float {trade_date} {c} off={off} 放弃: {str(exc)[:100]}")
                        else:
                            time.sleep(2 * (attempt + 1))
                if page is None:
                    break
                n = len(page)
                if n:
                    rows.append(page)
                if n < 5000:
                    break
                off += 5000
                time.sleep(0.05)
            if rows:
                parts.append(pd.concat(rows, ignore_index=True))
            time.sleep(0.05)
        if not parts:
            return None
        return pd.concat(parts, ignore_index=True)

    def fetch_block_trade(self, trade_date: str) -> pd.DataFrame:
        """拉取大宗交易 (按交易日查)"""
        logger.debug(f"拉取大宗交易: {trade_date}")
        df = self._pro.block_trade(
            trade_date=trade_date,
            fields=",".join(BLOCK_TRADE_COLS),
        )
        return _select_columns_or_empty(df, BLOCK_TRADE_COLS)

    def fetch_margin(self, trade_date: str) -> pd.DataFrame:
        """拉取融资融券 (按交易日查)"""
        logger.debug(f"拉取融资融券: {trade_date}")
        df = self._pro.margin(
            trade_date=trade_date,
            fields=",".join(MARGIN_COLS),
        )
        return _select_columns_or_empty(df, MARGIN_COLS)

    def fetch_index_weight(
        self, index_code: str, start_date: str, end_date: str
    ) -> pd.DataFrame:
        logger.debug(f"拉取指数成分: {index_code} {start_date}~{end_date}")
        df = self._pro.index_weight(
            index_code=index_code,
            start_date=start_date,
            end_date=end_date,
            fields=",".join(INDEX_WEIGHT_COLS),
        )
        return _select_columns_or_empty(df, INDEX_WEIGHT_COLS)

    def fetch_index_daily(
        self, ts_code: str, start_date: str, end_date: str
    ) -> pd.DataFrame:
        logger.debug(f"拉取指数日线: {ts_code} {start_date}~{end_date}")
        df = self._pro.index_daily(
            ts_code=ts_code,
            start_date=start_date,
            end_date=end_date,
            fields=",".join(INDEX_DAILY_COLS),
        )
        return _select_columns_or_empty(df, INDEX_DAILY_COLS)

    def fetch_stk_holdertrade(self, ann_date: str) -> pd.DataFrame:
        """按公告日拉股东增减持。接口会把同一条记录原样返回多次，这里去掉完全重复的行。"""
        logger.debug(f"拉取股东增减持: {ann_date}")
        frames = []
        limit = 3000
        offset = 0
        while True:
            df = self._pro.stk_holdertrade(
                ann_date=ann_date,
                fields=",".join(STK_HOLDERTRADE_COLS),
                limit=limit,
                offset=offset,
            )
            if df is None or df.empty:
                break
            frames.append(df)
            if len(df) < limit:
                break
            offset += limit
        if not frames:
            return pd.DataFrame(columns=STK_HOLDERTRADE_COLS)
        combined = pd.concat(frames, ignore_index=True)[STK_HOLDERTRADE_COLS]
        return combined.drop_duplicates(ignore_index=True)

    def fetch_idx_anns(self, ann_date: str) -> pd.DataFrame:
        logger.debug(f"拉取指数公告: {ann_date}")
        frames = []
        limit = 1000
        offset = 0
        while True:
            df = self._pro.idx_anns(
                ann_date=ann_date,
                fields=",".join(IDX_ANNS_COLS),
                limit=limit,
                offset=offset,
            )
            if df is None or df.empty:
                break
            frames.append(df)
            if len(df) < limit:
                break
            offset += limit
        combined = (
            pd.concat(frames, ignore_index=True)
            if frames
            else pd.DataFrame(columns=IDX_ANNS_COLS)
        )
        return _select_columns_or_empty(combined, IDX_ANNS_COLS)

    def fetch_etf_basic(
        self,
        ts_code: str | None = None,
        index_code: str | None = None,
        list_date: str | None = None,
        list_status: str | None = None,
        exchange: str | None = None,
        mgr: str | None = None,
    ) -> pd.DataFrame:
        logger.debug("拉取ETF基础信息")
        df = _fetch_with_field_split(
            lambda cols, offset=None, limit=None: self._pro.etf_basic(
                ts_code=ts_code,
                index_code=index_code,
                list_date=list_date,
                list_status=list_status,
                exchange=exchange,
                mgr=mgr,
                fields=",".join(cols),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            ),
            ETF_BASIC_COLS, key_cols=["ts_code"],
        )
        return _select_columns_or_empty(df, ETF_BASIC_COLS)

    def fetch_etf_index(
        self,
        ts_code: str | None = None,
        pub_date: str | None = None,
        base_date: str | None = None,
    ) -> pd.DataFrame:
        logger.debug("拉取ETF基准指数列表")
        df = self._pro.etf_index(
            ts_code=ts_code,
            pub_date=pub_date,
            base_date=base_date,
            fields=",".join(ETF_INDEX_COLS),
        )
        return _select_columns_or_empty(df, ETF_INDEX_COLS)

    def fetch_fund_daily(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取ETF基金日线: {trade_date}")
        df = self._pro.fund_daily(trade_date=trade_date, fields=",".join(FUND_DAILY_COLS))
        return _select_columns_or_empty(df, FUND_DAILY_COLS)

    def fetch_fund_adj(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取ETF基金复权因子: {trade_date}")
        df = self._pro.fund_adj(trade_date=trade_date, fields=",".join(FUND_ADJ_COLS))
        return _select_columns_or_empty(df, FUND_ADJ_COLS)

    def fetch_etf_share_size(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取ETF份额规模: {trade_date}")
        frames = []
        for exchange in ("SSE", "SZSE"):
            df = self._pro.etf_share_size(
                trade_date=trade_date,
                exchange=exchange,
                fields=",".join(ETF_SHARE_SIZE_COLS),
            )
            if df is not None and not df.empty:
                frames.append(df)
        combined = (
            pd.concat(frames, ignore_index=True)
            if frames
            else pd.DataFrame(columns=ETF_SHARE_SIZE_COLS)
        )
        return _select_columns_or_empty(combined, ETF_SHARE_SIZE_COLS)

    def fetch_etf_sh_cons(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取上交所ETF持仓组合: {trade_date}")
        frames = []
        limit = 3000
        offset = 0
        retry_delays = (0.2, 1.0)
        while True:
            stop_pagination = False
            for attempt, delay in enumerate((*retry_delays, None), start=1):
                try:
                    df = self._pro.etf_sh_cons(
                        trade_date=trade_date,
                        fields=",".join(ETF_SH_CONS_COLS),
                        limit=limit,
                        offset=offset,
                    )
                    break
                except Exception as exc:
                    if frames and "查询数据失败，请确认参数" in str(exc):
                        logger.warning(
                            f"etf_sh_cons {trade_date}: pagination stopped at offset={offset}: {exc}"
                        )
                        stop_pagination = True
                        break
                    if (
                        delay is not None
                        and isinstance(
                            exc,
                            (
                                requests.exceptions.ConnectionError,
                                requests.exceptions.Timeout,
                            ),
                        )
                    ):
                        logger.warning(
                            f"etf_sh_cons {trade_date}: page offset={offset} failed "
                            f"(attempt {attempt}), retry in {delay}s: {exc}"
                        )
                        time.sleep(delay)
                        continue
                    raise
            if stop_pagination:
                break
            if df is None or df.empty:
                break
            frames.append(df)
            if len(df) < limit:
                break
            offset += limit
        combined = (
            pd.concat(frames, ignore_index=True)
            if frames
            else pd.DataFrame(columns=ETF_SH_CONS_COLS)
        )
        return _select_columns_or_empty(combined, ETF_SH_CONS_COLS)

    def fetch_trade_cal(
        self,
        exchange: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        start_date = start_date if start_date is not None else "19900101"
        end_date = end_date if end_date is not None else dateutil.today()
        logger.info(f"拉取交易日历: {exchange} {start_date}~{end_date}")
        # 分段拉取 (t119, 2026-11-06): 端点对 trade_cal 单次区间超 ~1 年就回
        # [date_range_too_large] (实测 GFEX 20190101~20261231 / 一个年区间内也炸,
        # 20260101~20261231 通过)。原实现对整段一次性请求, 任何一次超限都抛异常
        # -> TradeCalSyncJob 的 for 循环被整体中断, 后面交易所与
        # calendar.load_from_parquet / update_last_date 全部跳过; 而 GFEX 是
        # ALL_EXCHANGES 的第 8 个 = 每轮必炸, trade_cal 游标因此永久停在旧值。
        # GFEX 更特殊: 本地 0 行 (上游对该所早期确实无数据), 于是 start 永远是
        # 19900101 -> 每轮都要求 37 年区间 -> 每轮必炸。
        # 修法: 按自然年切片, 逐片拉, 单片失败不拖垮其余 (空片也算成功, 只有当
        # 全部片都失败时才抛)。上游 2020/2021 对 GFEX 确实回 0 行 -> 允许空。
        frames = []
        last_err: Exception | None = None
        for seg_start, seg_end in dateutil.year_ranges(start_date, end_date):
            try:
                part = self._pro.trade_cal(
                    exchange=exchange,
                    start_date=seg_start,
                    end_date=seg_end,
                    fields=",".join(TRADE_CAL_COLS),
                )
            except Exception as exc:  # noqa: BLE001 — 单片失败只记录, 不中断
                last_err = exc
                logger.warning(f"trade_cal {exchange} {seg_start}~{seg_end} 失败: {exc}")
                continue
            if part is not None and not part.empty:
                frames.append(part)
        if not frames:
            if last_err is not None:
                raise last_err
            return pd.DataFrame(columns=TRADE_CAL_COLS)
        df = (
            pd.concat(frames, ignore_index=True)
            .drop_duplicates(subset=["exchange", "cal_date"], keep="last")
            .sort_values(["exchange", "cal_date"])
            .reset_index(drop=True)
        )
        df["is_open"] = df["is_open"].astype(str).map({"1": True, "0": False}).astype(object)
        # 空串 -> None (t119): 上游对交易所首日 trade_cal 的 pretrade_date 回 "",
        # 原样落盘后 DuckDB strptime(CAST(...)) 报 "Could not parse string \"\""
        # -> 整个 calendar 重载失败 (实测 GFEX 20221222 首两行)。
        for c in ("cal_date", "pretrade_date"):
            if c in df.columns:
                df[c] = [None if v is None or str(v).strip() in ("", "nan", "None") else str(v).strip()
                         for v in df[c].tolist()]
        return df[TRADE_CAL_COLS]

    def fetch_fut_basic(self, exchange: str, fut_type: str = "1") -> pd.DataFrame:
        logger.debug(f"拉取期货合约: exchange={exchange}, fut_type={fut_type}")
        # 主端点 tl.kaixin8.top 对 fields 投影有 13 列上限 (2026-11-12 实测:
        # 16 列全量报 invalid_params, 13 列返回 696 行)。走二分拆列, 与
        # basic/etf_basic 同一修法。
        df = _fetch_with_field_split(
            lambda cols, offset=None, limit=None: self._pro.fut_basic(
                exchange=exchange,
                fut_type=fut_type,
                fields=",".join(cols),
                **(dict(offset=offset, limit=limit) if offset is not None else {}),
            ),
            FUT_BASIC_COLS, key_cols=["ts_code"],
        )
        return _select_columns_or_empty(df, FUT_BASIC_COLS)

    def fetch_fut_daily(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取期货日线: {trade_date}")
        df = self._pro.fut_daily(trade_date=trade_date, fields=",".join(FUT_DAILY_COLS))
        return _select_columns_or_empty(df, FUT_DAILY_COLS)

    def fetch_fut_holding(self, trade_date: str) -> pd.DataFrame:
        """拉取期货持仓排名。

        坑 (2026-11-07 实测): 主端点 fut_holding 单次封顶 **4000** 行 (不是 5000),
        正常日真值可达 8k~11k (20261106 直取分页 = 10,811 行)。原来一次性调用
        -> 静默只拿 4000 行 (37%), 且残页守卫 _truncated_partition 按 ts_code 判,
        本表列名是 `symbol` -> guard 直接 return None, 截断完全看不见。
        本地 2026 全部 200 个分区**精确等于 4000 行**, 是系统性截断的指纹。
        改走 _fetch_paged(page_size=4000)。整行去重无损 (实测 10,811 行无重复)。
        """
        logger.debug(f"拉取期货持仓排名: {trade_date}")
        df = _fetch_paged(
            lambda offset=None, limit=None: self._pro.fut_holding(
                trade_date=trade_date,
                fields=",".join(FUT_HOLDING_COLS),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            ),
            page_size=4000,
        )
        return _select_columns_or_empty(_dedup_rows(df), FUT_HOLDING_COLS)

    def fetch_fut_wsr(self, trade_date: str) -> pd.DataFrame:
        """拉取期货仓单。

        同 fut_holding: 列名是 `symbol` 而非 `ts_code`, 残页守卫对它失效;
        20261106 实测 1355 行未触顶, 但触顶日是静默截断。改走 _fetch_paged。
        """
        logger.debug(f"拉取期货仓单: {trade_date}")
        df = _fetch_paged(
            lambda offset=None, limit=None: self._pro.fut_wsr(
                trade_date=trade_date,
                fields=",".join(FUT_WSR_COLS),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            ),
            page_size=4000,
        )
        return _select_columns_or_empty(_dedup_rows(df), FUT_WSR_COLS)

    def fetch_fut_settle(self, trade_date: str) -> pd.DataFrame:
        """拉取期货结算参数。

        20261030 本地只有 56 行 (只有中金所) 且 settle 全 null —— 主端点对该日
        其他 5 个所回空/超时, 属上游问题而非截断 (20261106 直取 898 行=满)。
        既然行数上限 4000 也可能被触顶 (2026-11 品种数增长), 一并改走分页,
        满页即翻, 不触顶时只多 0 次请求。
        """
        logger.debug(f"拉取期货结算参数: {trade_date}")
        df = _fetch_paged(
            lambda offset=None, limit=None: self._pro.fut_settle(
                trade_date=trade_date,
                fields=",".join(FUT_SETTLE_COLS),
                **({"limit": limit, "offset": offset} if offset is not None else {}),
            ),
            page_size=4000,
        )
        return _select_columns_or_empty(_dedup_rows(df), FUT_SETTLE_COLS)

    def fetch_fut_mapping(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取期货主力映射: {trade_date}")
        df = self._pro.fut_mapping(trade_date=trade_date, fields=",".join(FUT_MAPPING_COLS))
        return _select_columns_or_empty(df, FUT_MAPPING_COLS)

    def fetch_ft_limit(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取期货涨跌停: {trade_date}")
        df = self._pro.ft_limit(trade_date=trade_date, fields=",".join(FT_LIMIT_COLS))
        return _select_columns_or_empty(df, FT_LIMIT_COLS)

    def fetch_fut_weekly(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取期货周线: {trade_date}")
        df = self._pro.fut_weekly_monthly(
            trade_date=trade_date, freq="week", fields=",".join(FUT_WEEKLY_COLS),
        )
        return _select_columns_or_empty(df, FUT_WEEKLY_COLS)

    def fetch_fut_monthly(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取期货月线: {trade_date}")
        df = self._pro.fut_weekly_monthly(
            trade_date=trade_date, freq="month", fields=",".join(FUT_MONTHLY_COLS),
        )
        return _select_columns_or_empty(df, FUT_MONTHLY_COLS)

    def fetch_fut_index_daily(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取南华期货指数: {trade_date}")
        parts = []
        for code in FUT_INDEX_CODES:
            df = self._pro.fut_index_daily(
                ts_code=code, trade_date=trade_date, fields=",".join(FUT_INDEX_DAILY_COLS),
            )
            if df is not None and not df.empty:
                parts.append(df)
        combined = pd.concat(parts) if parts else pd.DataFrame(columns=FUT_INDEX_DAILY_COLS)
        return _select_columns_or_empty(combined, FUT_INDEX_DAILY_COLS)

    def fetch_fut_weekly_detail(self, week: str) -> pd.DataFrame:
        logger.debug(f"拉取期货品种周报: {week}")
        df = self._pro.fut_weekly_detail(
            week=week, fields=",".join(FUT_WEEKLY_DETAIL_COLS),
        )
        return _select_columns_or_empty(df, FUT_WEEKLY_DETAIL_COLS)

    def fetch_opt_basic(self, exchange: str) -> pd.DataFrame:
        logger.debug(f"拉取期权合约: exchange={exchange}")
        # 同 fut_basic: 主端点 fields 投影 13 列上限 (2026-11-12 实测 19 列挂 /
        # 12 列返回 12,838 行), 二分拆列。
        #
        # 分页必须真传 offset/limit (2026-11-21 定位的池耗尽真因): 主端点
        # opt_basic 无参数单发即返回满 12,000 行 (实测 SSE 12,850 / SZSE 8,538 /
        # CFFEX 10,660, 全部超单页上限), 而原先的 lambda 把 _fetch_paged 传来的
        # offset/limit 丢掉 -> 每页都拿回同一批 12,000 行, `len(nxt) < page_size`
        # 永不成立, 一口气翻满 max_pages=200 页 × 6 交易所 = 1,200 次重复请求,
        # 直接把代理池打空 -> [upstream_pool_exhausted] -> opt_basic 自 11-03 起
        # 0 分区。同期 opt_daily 正常, 说明 license 无问题, 是分页缺陷。
        df = _fetch_with_field_split(
            lambda cols, offset=None, limit=None: _pool_retry(
                lambda: self._pro.opt_basic(
                    exchange=exchange,
                    fields=",".join(cols),
                    **({"limit": limit, "offset": offset} if offset is not None else {}),
                ),
                what=f"opt_basic({exchange})", tries=2),
            OPT_BASIC_COLS, key_cols=["ts_code"],
        )
        # 翻页边界可能因上游排序变动而重复, 按 ts_code 去重 (保留最后一条)
        if df is not None and len(df):
            df = df.drop_duplicates(subset=["ts_code"], keep="last").reset_index(drop=True)
        return _select_columns_or_empty(df, OPT_BASIC_COLS)

    def fetch_opt_daily(self, trade_date: str) -> pd.DataFrame:
        logger.debug(f"拉取期权日线: {trade_date}")
        frames = []
        for exchange in OPTIONS_EXCHANGES:
            logger.debug(f"拉取期权日线: {trade_date} exchange={exchange}")
            df = self._pro.opt_daily(trade_date=trade_date, exchange=exchange, fields=",".join(OPT_DAILY_COLS))
            if df is not None and not df.empty:
                frames.append(df)
            time.sleep(0.2)
        if not frames:
            return pd.DataFrame(columns=OPT_DAILY_COLS)
        combined = pd.concat(frames, ignore_index=True)
        return _select_columns_or_empty(combined, OPT_DAILY_COLS)

    def fetch_sw_classify(self) -> pd.DataFrame:
        frames = []
        for src in self.SW_VERSIONS:
            logger.info(f"拉取申万行业分类: {src}")
            for level in ("L1", "L2", "L3"):
                # 主端点 index_classify 不带 fields 直接 invalid_params
                # (2026-11-12 实测; 显式 6 列 fields 返回 511 行)。
                df = self._pro.index_classify(level=level, src=src,
                                              fields=",".join(SW_CLASSIFY_COLS))
                if df is not None and not df.empty:
                    df["src"] = src
                    frames.append(df)
        if not frames:
            return pd.DataFrame(columns=SW_CLASSIFY_COLS)
        result = pd.concat(frames, ignore_index=True)
        return result[SW_CLASSIFY_COLS]

    def fetch_sw_member(self, draft_path: str | Path | None = None) -> pd.DataFrame:
        """申万一级成分 (双版本)。draft_path 给定时断点续跑: 每轮只啃没啃动的键。

        主端点 index_member_all 池配额极低 (2026-11-20 实测: 首发能过,
        循环几发即死), 整表单轮全量不现实 —— 逐发 _pool_retry + 断点稿,
        凑齐前 job 保持失败让下一轮继续。不带 fields 会 invalid_params /
        列投影超上限 (2026-11-12 实测; 11 列 fields 正常)。
        """
        if draft_path is None:
            draft_path = Path(tempfile.mkdtemp(prefix="zs_sw_member_")) / "draft.parquet"
        draft = _MemberDraft(Path(draft_path))
        l1_lists: list[list[str]] = []
        expected: set[tuple] = set()
        for src in self.SW_VERSIONS:
            l1_df = _pool_retry(
                lambda src=src: self._pro.index_classify(
                    level="L1", src=src, fields=",".join(SW_CLASSIFY_COLS)),
                what=f"index_classify({src})")
            if l1_df is None or l1_df.empty:
                continue
            codes = l1_df["index_code"].tolist()
            l1_lists.append(codes)
            expected |= {(c, n) for c in codes for n in ("Y", "N")}
            logger.info(f"拉取申万行业成分({src}): {len(codes)} 个一级行业")
        draft.prune(expected)
        logger.info(f"sw_member 断点稿: 需 {len(expected)} 键, 已完成 {len(draft.done)}")
        t0, over_budget = time.monotonic(), False
        for codes in l1_lists:
            for l1_code in codes:
                for is_new in ("Y", "N"):
                    if (l1_code, is_new) in draft.done:
                        continue
                    if time.monotonic() - t0 > MEMBER_ROUND_BUDGET_S:
                        over_budget = True
                        break
                    df = _pool_retry(
                        lambda c=l1_code, n=is_new: self._pro.index_member_all(
                            l1_code=c, is_new=n, fields=",".join(SW_MEMBER_COLS)),
                        what=f"index_member_all({l1_code}/{is_new})", tries=2)
                    if df is not None and not df.empty:
                        draft.add(df)
                    else:
                        draft.add_empty(l1_code, is_new)
                    time.sleep(0.2)
            if over_budget:
                break
        draft.save()
        missing = expected - draft.done
        if missing:
            raise RuntimeError(
                f"index_member_all 断点稿 {len(draft.done)}/{len(expected)} 未凑齐"
                f" (缺 {len(missing)} 键, 超预算={over_budget}), 下一轮续跑")
        result = draft.frame()
        draft.clear()
        if result.empty:
            return pd.DataFrame(columns=SW_MEMBER_COLS)
        result = (
            result
            .drop_duplicates(subset=["ts_code", "l3_code", "in_date"], keep="last")
            .reset_index(drop=True)
        )
        return _select_columns_or_empty(result, SW_MEMBER_COLS)

    def fetch_sw_daily(
        self, ts_code: str, start_date: str, end_date: str
    ) -> pd.DataFrame:
        logger.debug(f"拉取申万行业日线: {ts_code} {start_date}~{end_date}")
        df = self._pro.sw_daily(
            ts_code=ts_code,
            start_date=start_date,
            end_date=end_date,
            fields=",".join(SW_DAILY_COLS),
        )
        return _select_columns_or_empty(df, SW_DAILY_COLS)

    def fetch_ci_member(self, draft_path: str | Path | None = None) -> pd.DataFrame:
        # 主端点 ci_index_member 不带 fields 时断时续 (2026-11-12 实测同一请求
        # 6 连 invalid_params / 隔 25s 又 4 成 —— 投影超限与限速伪装混在一起)。
        # 显式带 11 列 fields (≤13 上限) 稳定返回。2026-11-20 起叠加断点续跑:
        # 池配额低 (首发能过, 循环几发即死), 逐发退避 + draft 跨轮累计。
        _f = ",".join(CI_MEMBER_COLS)
        initial_df = _pool_retry(lambda: self._pro.ci_index_member(fields=_f),
                                 what="ci_index_member(基线)")
        if initial_df is None or initial_df.empty:
            return pd.DataFrame(columns=CI_MEMBER_COLS)
        l1_codes = initial_df["l1_code"].unique().tolist()
        logger.info(f"拉取中信行业成分: {len(l1_codes)} 个一级行业")
        if draft_path is None:
            draft_path = Path(tempfile.mkdtemp(prefix="zs_ci_member_")) / "draft.parquet"
        draft = _MemberDraft(Path(draft_path))
        expected = {(c, n) for c in l1_codes for n in ("Y", "N")}
        draft.prune(expected)
        logger.info(f"ci_member 断点稿: 需 {len(expected)} 键, 已完成 {len(draft.done)}")
        t0, over_budget = time.monotonic(), False
        for l1_code in l1_codes:
            if over_budget:
                break
            for is_new in ("Y", "N"):
                if (l1_code, is_new) in draft.done:
                    continue
                if time.monotonic() - t0 > MEMBER_ROUND_BUDGET_S:
                    over_budget = True
                    break
                df = _pool_retry(
                    lambda c=l1_code, n=is_new: self._pro.ci_index_member(
                        l1_code=c, is_new=n, fields=_f),
                    what=f"ci_index_member({l1_code}/{is_new})", tries=2)
                if df is not None and not df.empty:
                    draft.add(df)
                else:
                    draft.add_empty(l1_code, is_new)
                time.sleep(0.2)
        draft.save()
        missing = expected - draft.done
        if missing:
            raise RuntimeError(
                f"ci_index_member 断点稿 {len(draft.done)}/{len(expected)} 未凑齐"
                f" (缺 {len(missing)} 键, 超预算={over_budget}), 下一轮续跑")
        result = draft.frame()
        draft.clear()
        if result.empty:
            return pd.DataFrame(columns=CI_MEMBER_COLS)
        result = (
            result
            .drop_duplicates(subset=["ts_code", "l3_code", "in_date"], keep="last")
            .reset_index(drop=True)
        )
        return _select_columns_or_empty(result, CI_MEMBER_COLS)


def _select_columns_or_empty(df: pd.DataFrame | None, columns: list[str]) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=columns)
    missing = [c for c in columns if c not in df.columns]
    if missing:
        df[missing] = pd.NA  # ponytail: Tushare may omit columns added after early dates (e.g. limit_status)
    return df[columns]


def _dedup_rows(df: pd.DataFrame | None) -> pd.DataFrame | None:
    """整行去重。

    share_float 不能按 (ts_code, float_date) 去重 —— 同一天同一票有多行 (不同
    持有人/批次), 实测 301533.SZ 单日 13,656 行只有 6,829 个 5-key 组合。
    但上游分页会**重复投放**同一整行 (100k 窗口内 102,489 行只有 68,354 个唯一
    5-key, 整行重复更早出现), 所以整行去重是必需的且无损。
    """
    if df is None or len(df) == 0:
        return df
    return df.drop_duplicates(ignore_index=True)


class OffsetCapReached(RuntimeError):
    """上游 offset 硬上限已到但最后一页仍是满页 —— 分页无法取全, 需更细分片。"""


class PaginationStalled(RuntimeError):
    """翻页拿回与上一页完全相同的行 —— 分页参数没传导到底层请求的指纹。

    opt_basic 2026-11-21: lambda 吞掉 offset/limit, 每页重复返回同一批 12,000
    行, `len(nxt) < page_size` 永不成立, 翻满 200 页 × 6 交易所 = 1,200 次重复
    请求把代理池打空, 整表 20 天 0 分区。这个护栏让同类缺陷在第 2 页就炸出来,
    而不是烧光额度后报一个误导性的 upstream_pool_exhausted。
    """


class FieldProjectionCapReached(RuntimeError):
    """单次请求的 fields 投影超过该端点上限 (实测 stock_basic/etf_basic = 13 列)。

    与行数上限不同, 这是**未文档化的列数上限**: 超出时上游直接抛
    `[invalid_params] 业务参数缺失或格式不合法`, 与真正参数错误的报错一模一样,
    所以修复前完全无法区分 (2026-11-03/04 实测: basic/etf_basic/ci_member 三张
    快照表每晚 16:00 稳定失败, 报的就是这条)。
    """


def _is_field_projection_error(err: BaseException) -> bool:
    msg = str(err)
    return "[invalid_params]" in msg and "业务参数" in msg


def _fetch_with_field_split(call, columns: list[str], *, key_cols: list[str],
                            page_size: int = 5000, max_pages: int = 200,
                            depth: int = 0) -> pd.DataFrame | None:
    """按列分片取数: 端点对 fields 投影有上限时, 拆成两半各取一次再按键合并。

    call(fields: list[str], offset: int | None, limit: int | None) -> DataFrame

    不硬编码上限值, 而是"整取失败就二分"递归 —— 各端点上限不同 (stock_basic
    实测 13 列, balancesheet 152 列可一次取), 二分不会误伤能整取的接口。
    """
    try:
        return _fetch_paged(
            lambda offset=None, limit=None: call(columns, offset, limit),
            page_size=page_size, max_pages=max_pages,
        )
    except FieldProjectionCapReached:
        raise
    except Exception as exc:  # noqa: BLE001
        if not _is_field_projection_error(exc) or len(columns) <= 2 or depth >= 4:
            raise
        mid = len(columns) // 2
        left_cols = columns[:mid]
        right_cols = (key_cols if all(k in columns[:mid] for k in key_cols) else []) + columns[mid:]
        logger.warning(
            f"fields 投影 {len(columns)} 列被上游拒绝, 二分重取 "
            f"({len(left_cols)}+{len(right_cols)} 列, depth={depth})"
        )
        left = _fetch_with_field_split(call, left_cols, key_cols=key_cols,
                                       page_size=page_size, max_pages=max_pages,
                                       depth=depth + 1)
        right = _fetch_with_field_split(call, right_cols, key_cols=key_cols,
                                        page_size=page_size, max_pages=max_pages,
                                        depth=depth + 1)
        if left is None or len(left) == 0:
            return right
        if right is None or len(right) == 0:
            return left
        merged = left.merge(right, on=key_cols, how="outer", suffixes=("", "__r"))
        # 右半可能覆盖了部分同名列, 优先保留左半非空、否则取右半
        for c in list(merged.columns):
            if c.endswith("__r"):
                base = c[:-3]
                if base in merged.columns:
                    merged[base] = merged[base].where(merged[base].notna(),
                                                      merged[c])
                    merged = merged.drop(columns=[c])
                else:
                    merged = merged.rename(columns={c: base})
        return merged


def _page_fingerprint(df) -> tuple:
    """一页数据的内容指纹: (行数, 首行, 末行)。用于识别'翻页原地打转'。"""
    if df is None or len(df) == 0:
        return ()
    return (len(df), tuple(map(str, df.iloc[0].tolist())),
            tuple(map(str, df.iloc[-1].tolist())))


def _fetch_paged(fn, page_size: int = 5000, max_pages: int = 200,
                 max_offset: int | None = None) -> pd.DataFrame | None:
    """调用 tushare 接口并自动 offset 分页取全量。

    tushare 单次返回上限 5000 行。返回行数**正好等于 5000** 时, 无法区分
    "刚好满页" 和 "被接口截断", 而误判为未截断会静默丢数据 —— 实测 adj_factor
    单日真实 5578 行, 不翻页只拿到 5000 (丢 578 行 ≈ 10%)。

    因此: 先取一页, 满页则继续 offset 翻页, 直到取不满一页为止。
    对不触及上限的接口 (daily/daily_basic/stk_limit 实测), 不会多发请求。

    max_offset: 有的端点对 offset 设硬上限 (实测 datahubco share_float =
    100,000, 超过直接返回 `[local_validation] share_float offset must not
    exceed 100000`)。不设这个护栏时, 大日子会**抛错而不是截断** —— 20240219
    真实 102,489 行, 走到 offset=102000 就整日拉取失败, 该日永远补不上
    (2026-11-02 实测: 这是 t92 补漏里唯一补不上的非空日)。到上限后若最后一页
    仍是满页, 抛 `OffsetCapReached`, 由调用方决定是否换更细的分片策略。

    fn 签名: fn(offset=None, limit=None) → DataFrame | None。
    首调用 offset=None (不带 offset/limit 参数), 后续调用带上。
    """
    df = fn()
    if df is None or len(df) < page_size:
        return df
    parts = [df]
    prev_fp = _page_fingerprint(df)
    offset = len(df)
    for _ in range(max_pages - 1):
        if max_offset is not None and offset > max_offset:
            raise OffsetCapReached(
                f"offset cap {max_offset} reached; collected "
                f"{sum(len(p) for p in parts)} rows")
        nxt = fn(offset=offset, limit=page_size)
        if nxt is None or len(nxt) == 0:
            break
        fp = _page_fingerprint(nxt)
        if fp == prev_fp:
            # 翻页护栏 (2026-11-21 opt_basic 教训): offset 变了但返回同一批行,
            # 说明分页参数被调用方吞掉。继续翻只会重复烧池额度。
            raise PaginationStalled(
                f"翻页无进展: offset={offset} 返回的行与上一页完全相同 "
                f"({len(nxt)} 行, 已收集 {sum(len(p) for p in parts)} 行) — "
                f"分页参数多半没传到底层请求, 检查调用方 lambda 是否透传 offset/limit")
        prev_fp = fp
        parts.append(nxt)
        if len(nxt) < page_size:
            break
        offset += len(nxt)
        if max_offset is not None and offset > max_offset:
            raise OffsetCapReached(
                f"offset cap {max_offset} reached; last page full "
                f"(collected {sum(len(p) for p in parts)} rows)")
        time.sleep(0.05)
    else:
        # for 未 break: 跑满 max_pages 仍是满页。不许静默返回半份数据。
        raise PaginationStalled(
            f"翻页达到 max_pages={max_pages} 仍未见不满页 "
            f"(已收集 {sum(len(p) for p in parts)} 行) — 检查 page_size 与端点上限")
    return pd.concat(parts, ignore_index=True)
