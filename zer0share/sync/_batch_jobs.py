"""sync/_batch_jobs.py — 把原 bulk 的 27 张表注册成 BatchSyncJob。

这里每张表的 kind / api / 参数 都来自 bulk.build_tables 的注册表, 但
**接口参数经过实测校正** (探测脚本 probe_columns*.py):

  weekly       实测 trade_date=20260101 返回空; ts_code+start/end 有数据 →
               归为 kind="stock" (逐只查), 不是按日批量
  forecast     实测 start_date/end_date/ann_date 全部返回空; 只有 period 有数据 →
               归为 kind="quarter" (按季末查)
  fund_portfolio 实测必须带 period → kind="quarter"
  us_daily / moneyflow_ind / moneyflow_hsgt
               接口未开通或超出积分范围 → 不注册 (声明只会让 sync 空跑)

分区路径一律由 catalog spec 派生 (_part_dir), 与 job 引擎其它表一致。
"""
from __future__ import annotations

import os

import pyarrow.parquet as pq
from loguru import logger

from zer0share.catalog import (
    WEEKLY_SPEC, MONTHLY_SPEC, MONEYFLOW_SPEC, MARGIN_DETAIL_SPEC,
    HK_HOLD_SPEC, TOP_LIST_SPEC, TOP_INST_SPEC, CB_DAILY_SPEC,
    INDEX_DAILYBASIC_SPEC, INCOME_SPEC, BALANCESHEET_SPEC, CASHFLOW_SPEC,
    FINA_INDICATOR_SPEC, DIVIDEND_SPEC, FORECAST_SPEC, STK_HOLDERNUMBER_SPEC,
    TOP10_HOLDERS_SPEC, TOP10_FLOATHOLDERS_SPEC, STK_MANAGERS_SPEC,
    STK_REWARDS_SPEC, FUND_PORTFOLIO_SPEC, SHIBOR_SPEC, REPURCHASE_SPEC,
    CB_BASIC_SPEC, FUND_NAV_SPEC, FUND_SHARE_SPEC, REPO_DAILY_SPEC,
)
from zer0share.sync._batch import BatchSyncJob
from zer0share.storage import DailyPartitionStore, SnapshotStore

# 表名 -> (kind, 额外取数参数, date_col[, query_col])
# kind: date=按交易日批量 / stock=逐只 / full_stock=逐只全史(周更) /
#       quarter=按季末 / snapshot=一次性快照
# query_col (t210): 取数时传的日期参数名, 缺省 = date_col。用于「查询键 ≠
#   分区键」的表 (dividend 按 ann_date 查、按 end_date 分区)。
# page_size (t213, 第 5 项): 上游单请求行数硬上限 < PAGE_SIZE 的表
#   (fina_indicator 只回 100 行) 用它强制按小页翻页。
BATCH_TABLES: dict[str, tuple] = {
    # ---- 按日批量 (date=*) ----
    "moneyflow":        ("date", {}, "trade_date"),
    # weekly / monthly (2026-11-14): 接口支持 trade_date, 但只在该周期最后一个
    # 交易日有数据 —— 传周中/月中日期返 0 行 (实测 weekly trade_date=20261111
    # 返 0 / 20210514 返 4377)。2026-10 的探针用 20260101 (周四) 得空结论,
    # 于是这两张表被配成 kind="stock" 逐只拉 5923 只 (实测 4.5s/只 ≈ 7.4h/表,
    # 一轮预算 ~200s/表), 每晚只能啃 100~300 只且断点反复归零 -> 分区永久停在
    # 头部几百行 (实测 20261030/20261106 各 206 行, 20261113 122 行, 真值 5650)。
    # 改回按日拉 + cadence 收敛成周末/月末: weekly 一天一次请求 ~20s 返 5652 行,
    # 全表从 7h 降到秒级。历史回补同理 (月度 12 次/年, 周度 51 次/年)。
    "weekly":           ("date", {}, "trade_date"),
    "monthly":          ("date", {}, "trade_date"),
    # 主端点 tl.kaixin8.top 实测 (2026-11-04): margin_detail 不带 exchange 参数
    # 只返 ETF 两融 (~2368 行/日, 无个股); 带 exchange=SZSE 返全量合并集
    # (4485 行/日, 含 000001.SZ / 600519.SH, 与 datahubco 全量集一致)。
    # 备用端点无此怪癖, 但带该参数两端点均正确 -> 常传。
    "margin_detail":    ("date", {"exchange": "SZSE"}, "trade_date"),
    "hk_hold":          ("date", {}, "trade_date"),
    "top_list":         ("date", {}, "trade_date"),
    "top_inst":         ("date", {}, "trade_date"),
    "index_dailybasic": ("date", {}, "trade_date"),
    "cb_daily":         ("date", {}, "trade_date"),
    # shibor (2026-11-15 订正): 参数名不是 `date` 也不是 trade_date 有效用法 ——
    # 实测 pro.shibor(date='20261113') 恒 `[invalid_params]`; trade_date=... 虽不报错
    # 但**忽略该值**, 只返最近 2000 行 (实测传 20150105 仍返 20181008~20261113),
    # 按日循环等于每晚白打 N 次请求且筛不出目标日。该接口只认
    # start_date/end_date 窗口 -> 改 kind="window"。此前配成 date 的后果: shibor
    # 静默停在 20261102 (日志每晚 `invalid_params x7~x9`, 无 ERROR 无告警)。
    # 返回列仍叫 date (spec.date_column 保持 "date", merge 用)。
    "shibor":           ("window", {}, "date"),
    # 逆回购公告: 无交易日维度, 接口只认 start_date/end_date 窗口, 返回
    # ann_date/end_date。分区键取 ann_date (见 REPURCHASE_SPEC)
    "repurchase":       ("window", {}, "ann_date"),
    # ---- 逐只查 (财报类) ----
    # 财报四表 (2026-11-15 实测结论):
    #   income / balancesheet / cashflow / fina_indicator 对 period (以及
    #     end_date / ann_date) 的无 ts_code 全市场查询在这个端点不可用:
    #     16:43 实测 period=20260930 三次重试全 upstream_pool_exhausted,
    #     另一次 Read timed out; 而 ts_code=000001.SZ&period=20260930 正常回 2 行。
    #     上线过一次 kind="period" -> fina_indicator 连续 5 轮零进度, 已回退。
    #   period 代码路径 (recent_periods / _fetch_periods / 游标语义) 保留待用:
    #     若上游恢复全市场按报告期出数, 把下面任意一张表改成 "period" 即可,
    #     并先单表直连验证 period=YYYYMMDD 不带 ts_code 的行数与耗时。
    "income":            ("stock", {}, "end_date"),
    "balancesheet":      ("stock", {}, "end_date"),
    "cashflow":          ("stock", {}, "end_date"),
    # fina_indicator (t213, 2026-11-19 巡检探针): 与 dividend(t210) 同族的
    # end_date 窗口语义 + 全市场模式被拒 (ann_date/end_date 无 ts_code 全
    # pool_exhausted) —— 游标越过 20260930 后逐只窗口恒 0 行, 结构性冻死
    # 直到 2027-01。全市场不可用而全史可用: 逐只无窗口返 100 行 (<5000
    # 非截断, 11-19 探针), 即真实全史。改 full_stock 挂周日周更 (同
    # stk_rewards); 日更跳过不再伪装进度 (t201 教训)。income/balancesheet/
    # cashflow 游标仍在窗内未冻结, 暂不动, 若复发同改。
    # 第 5 项 page_size=100: 上游对 fina_indicator 单请求硬性只回 100 行
    # (limit=5000 实测仍 100, offset=200 可取到 1998 年老行) —— 000001.SZ
    # 全史 235 行, 不翻页会静默丢 57%。五元组 = (kind, extra, date_col,
    # query_col, page_size)。
    # t372 第 6 项 "incremental": 默认逐股带 end_date 窗口增量取数
    # (窗口 = 游标-400d ~ today, 每股翻页 5-10 → 1-2 次, 周日全量 3.6h → <40min);
    # 距上次全史 >90 天自动升级全史兜底, sync --full-scan 强制全史。
    "fina_indicator":    ("full_stock", {}, "end_date", None, 100, "incremental"),
    # dividend (t210, 2026-11-19 直连探针改 date): 上游新行按 ann_date(公告日)
    # 到达, 但 start/end 窗口过滤的是 end_date(报告期) —— 逐只滚动窗口恒 0 行,
    # 全表自 20261029 静默冻结。探针 (scratch/probe_t210.py): ann_date=20261118
    # 返 12 行 (样本 end_date=20260930)、20261105 返 60+ 行 → 全市场按公告日
    # 可用 (11-13 注释"ann_date 全市场不可用"仅对 fina_indicator period 成立)。
    # 四元组第 4 项 = query_col: 查询用 ann_date, 分区/merge 仍落 end_date。
    "dividend":          ("date", {}, "end_date", "ann_date"),
    "stk_holdernumber":  ("stock", {}, "end_date"),
    "top10_holders":     ("stock", {}, "end_date"),
    "top10_floatholders": ("stock", {}, "end_date"),
    # stk_managers (t210): 分区键本就是 ann_date → 改按日全市场 (探针
    # ann_date=20261118 返 40 行)。原 kind=stock 逐只 5924 请求/轮, 03:00
    # 那轮 67/67 全被分钟级限流 minute_upstream_busy 打死; 按日 1 请求/天根治。
    "stk_managers":      ("date", {}, "ann_date"),
    # stk_rewards (t210): 上游无全市场模式 (探针 ann_date/无参/period 全
    # pool_exhausted 或被忽略 → ts_code 无窗返 1428 行=全史, period 参数无效),
    # 且 start/end 过滤 end_date 使滚动窗口恒 0。唯一可行 = 每周按股全史
    # upsert (full_stock, 5924 只 ×~2.5s ÷6 workers ≈ 41min, 挂周日 cron
    # weekly_full_zer0share.sh; 日更 --all 自动跳过, 不再贡献假失败)。
    "stk_rewards":       ("full_stock", {}, "end_date"),
    # ---- 按季末查 ----
    "forecast":          ("quarter", {}, "end_date"),
    "fund_portfolio":    ("quarter", {}, "end_date"),
    # ---- 一次性快照 ----
    # cb_basic 实测 (2026-11-13): 无参数直接 invalid_params, 只接受 trade_date 或
    # ts_code; 而历史分区是按 list_date 一券一分区 (backfill 的 codelist 模式建的),
    # 与"按 trade_date 取全量快照"语义冲突。该表只是债券元数据 (因子研究不用),
    # 走 SNAPSHOT_SKIP 明确跳过并保留原文件, 不再每轮伪造一次同步失败。
    "cb_basic":          ("snapshot", {}, "trade_date"),
    "fund_nav":          ("snapshot", {}, "nav_date"),
    # fund_share / repo_daily 原配 snapshot (无参数) -> 上游实测必报
    # [invalid_params] (只接受 trade_date / ts_code), 自 2026-11-02 起零产出。
    # 磁盘布局本就是 date=YYYYMMDD 分区 + trade_date 列, 与 kind=date 完全一致,
    # 改回按交易日拉全市场 (实测 fund_share 1720 行/日, repo_daily 44 行/日)。
    "fund_share":        ("date", {}, "trade_date"),
    "repo_daily":        ("date", {}, "trade_date"),
}

_SPECS = {
    "weekly": WEEKLY_SPEC, "monthly": MONTHLY_SPEC, "moneyflow": MONEYFLOW_SPEC,
    "margin_detail": MARGIN_DETAIL_SPEC, "hk_hold": HK_HOLD_SPEC,
    "top_list": TOP_LIST_SPEC, "top_inst": TOP_INST_SPEC, "cb_daily": CB_DAILY_SPEC,
    "index_dailybasic": INDEX_DAILYBASIC_SPEC, "income": INCOME_SPEC,
    "balancesheet": BALANCESHEET_SPEC, "cashflow": CASHFLOW_SPEC,
    "fina_indicator": FINA_INDICATOR_SPEC, "dividend": DIVIDEND_SPEC,
    "forecast": FORECAST_SPEC, "stk_holdernumber": STK_HOLDERNUMBER_SPEC,
    "top10_holders": TOP10_HOLDERS_SPEC, "top10_floatholders": TOP10_FLOATHOLDERS_SPEC,
    "stk_managers": STK_MANAGERS_SPEC, "stk_rewards": STK_REWARDS_SPEC,
    "fund_portfolio": FUND_PORTFOLIO_SPEC, "shibor": SHIBOR_SPEC,
    "repurchase": REPURCHASE_SPEC, "cb_basic": CB_BASIC_SPEC, "fund_nav": FUND_NAV_SPEC,
    "fund_share": FUND_SHARE_SPEC, "repo_daily": REPO_DAILY_SPEC,
}

# snapshot 表 fund_nav 历史上只抓了单只 ETF (510300) 的历史, 全市场拉取
# 需要另一套 symbol 枚举, 本次不自动全量; 保留接口但默认跳过。
# cb_basic (2026-11-13): 上游无参数调用直接 invalid_params (只认 trade_date /
# ts_code), 而历史分区按 list_date 一券一分区; 语义不一致 + 本仓因子研究不用
# 该表, 明确跳过而不是每轮失败一次。
SNAPSHOT_SKIP = {"fund_nav", "cb_basic"}

# 周期表: 数据只在每周/每月最后一个交易日发布, 按日拉时要先收敛成周期末。
CADENCE_TABLES = {"weekly": "week", "monthly": "month"}

# 需要「薄分区自愈」的表: 历史上被按股逐只拉导致分区残缺的表。
# (weekly/monthly 实测分区 206 行 vs 真值 5650; 其余按日表由 t115 残页守卫在
#  写入时拦截, 不会固化残缺分区, 无需每轮扫元数据。)
HEAL_THIN_TABLES = {"weekly", "monthly"}


def _part_dir(d, spec) -> DailyPartitionStore:
    return DailyPartitionStore(d.joinpath(*spec.path_parts))


def build_batch_jobs(cfg, fetcher, codes: list[str] | None = None) -> list[BatchSyncJob]:
    """注册 27 张 BatchSyncJob。codes 为按股票拉取的 ts_code 清单
    (通常来自 stock_basic 快照), 空则按股票类表全部跳过。"""
    d = cfg.data_dir
    pro = getattr(fetcher, "_pro", None) or getattr(fetcher, "pro", None)
    if pro is None:
        raise RuntimeError("fetcher 未暴露 pro 句柄, 无法批量取数")

    weekly_full = os.environ.get("ZER0SHARE_WEEKLY_FULL") == "1"
    jobs: list[BatchSyncJob] = []
    for name, entry in BATCH_TABLES.items():
        kind, extra, date_col = entry[0], entry[1], entry[2]
        query_col = entry[3] if len(entry) > 3 else None
        page_size = entry[4] if len(entry) > 4 else None
        # t372: 第 6 项 mode="incremental" 透传给 job.incr_mode (registry 是 tuple)
        mode = entry[5] if len(entry) > 5 else None
        spec = _SPECS[name]
        if kind == "snapshot":
            if name in SNAPSHOT_SKIP:
                logger.info(f"batch job {name}: 默认跳过 (需显式 symbol 列表)")
                continue
            store = _part_dir(d, spec)
            job = BatchSyncJob(
                table_name=name, spec=spec, pro=pro, store=store,
                kind="snapshot", api_name=name,
                extra_params=extra,
            )
        else:
            if kind == "full_stock" and not weekly_full:
                # t210: 周更全史表日更跳过 (报表显式记录, 不是静默)。
                logger.info(f"batch job {name}: full_stock 周更表, 日更跳过 "
                            f"(周日 weekly_full_zer0share.sh, "
                            f"ZER0SHARE_WEEKLY_FULL=1)")
                continue
            store = _part_dir(d, spec)
            job = BatchSyncJob(
                table_name=name, spec=spec, pro=pro, store=store,
                kind=kind, api_name=name, date_col=date_col,
                query_col=query_col,
                page_size=page_size,
                codes=codes or [], extra_params=extra,
                cadence=CADENCE_TABLES.get(name),
                heal_thin=name in HEAL_THIN_TABLES,
            )
            if mode == "incremental":
                job.incr_mode = True
        jobs.append(job)
    logger.info(f"batch jobs 注册完成: {len(jobs)} 张表")
    return jobs


def load_codes(data_dir) -> list[str]:
    """从 stock/basic 快照读 ts_code 清单, 供逐只拉取的表使用。"""
    path = data_dir.joinpath("stock", "basic", "data.parquet")
    if not path.exists():
        logger.warning(f"stock/basic 不存在 ({path}), 逐只拉取的表将无代码可用")
        return []
    tbl = pq.read_table(path, columns=["ts_code"])
    return sorted({str(x) for x in tbl.column("ts_code").to_pylist() if x})
