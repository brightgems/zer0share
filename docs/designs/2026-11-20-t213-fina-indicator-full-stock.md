# DESIGN t213：fina_indicator 结构性冻死 → full_stock 周更 + page_size 翻页

日期：2026-11-20 ｜ 前置：t210 (`09d0189`) ｜ 授权：用户 2026-11-20「同意」

## 问题（2026-11-19 23:00 巡检探针实证）
- 16:00 sync fina_indicator 12/13/14 轮零进度，游标停 20261028。
- 全市场查询（ann_date/end_date 不带 ts_code）全部 `upstream_pool_exhausted`
  → 端点无全市场模式。
- 逐只窗口查询恒 0 行：窗口过滤的是 `end_date`（分区键），与 t210 dividend
  完全同族。游标越过 20260930 后结构性冻死至 2027-01（20261231 期 2027-01
  才公告），晚公告的 Q3 行永远落不进；t201 口径下继续伪装成功。

## 探针补充（2026-11-20 00:5x，主端点直连）
- 逐只无窗口：`limit=5000` 仍只回 **100 行**（单请求硬上限），且
  end_date max 随请求偏移下移 → **offset 翻页可用，100 行是截断不是全史**。
- 000001.SZ 全史实测 **235 行 / 123 个报告期（19891231→20260930）**
  → 不翻页会静默丢 57% 历史（巡检报告里「<5000 非截断」的判断是错的，
  当时未做 offset 位移对照）。

## 修法（偏离巡检报告倾向的 period 枚举方案，理由：复用既有机制）
1. `_batch_jobs.py`：`fina_indicator` → `("full_stock", {}, "end_date", None, 100)`
   - full_stock = 逐只无窗口全史 upsert（t210 为 stk_rewards 建好，含
     query_col≠date_col 时绕过 exists-skip）；挂周日 07:00
     `weekly_full_zer0share.sh`（`ZER0SHARE_WEEKLY_FULL=1`）；日更显式
     SKIP 不再伪装进度（t201 教训）。
2. `_batch.py`：BatchSyncJob 新增 `page_size`（第 5 个 registry 槽位），
   透传到 `_fetch_paged`——**修掉存量隐患**：`paginate='auto'` 只看首请求
   是否 5000 行满，永不翻页，全库所有 full_stock/stock 表同样受单请求
   上限影响；page_size 显式时按小页判满翻页。
3. `weekly_full_zer0share.sh`：`--tables stk_rewards,fina_indicator`。
4. 测试：`test_period_kind`（新断言 full_stock+page_size=100）、
   `test_table_time_cap`（fake_fetch 签名补 page_size）、
   `test_pipeline`（registry expected 摘除两张周更表，60→58；此测试在
   t210 后已是存量失败，本次一并修复）。

## 验证
- smoke：`_fetch_paged(page_size=100)` 000001.SZ → 235 行、123 报告期、
  end_date 19891231→20260930 ✅
- pytest 全量 646 passed ✅
- 日更 dry-run：fina_indicator/stk_rewards 报「full_stock 周更表, 日更跳过」✅
- 待观察：2026-11-22 周日 07:00 周更全量跑（首刷预估 60~90 min，5924 只
  × ~3 请求）；巡检核对 ann_date>20261024 的晚公告 Q3 行落库。

## 范围控制
income/balancesheet/cashflow 游标仍在窗内未冻结，不动；若复发同改
（同族病，registry 加 5 槽位即可）。period 枚举方案不再需要——全史
3 请求/只 已足够便宜。
