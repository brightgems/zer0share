# DESIGN t372：full_stock 周更表增量化（fina_indicator / stk_rewards）

日期：2026-12-23　作者：林克　状态：待乔治确认后交 Cline 实施

## 1. 背景与实测证据（2026-12-23 巡检）

weekly_full_zer0share.sh（周日 07:00，`timeout 4h` + `ZER0SHARE_MAX_TABLE_SECONDS=12000`
+ `--budget-seconds 12600`）跑 `basic,industry,ci_member,fut_basic,opt_basic,stk_rewards,fina_indicator`。

- **fina_indicator 被 4h 墙掐死**：12-20 那轮 07:00 起跑，10:35 仍在写
  （5930 只 / 643,851 行 / 7887s，最后 39 只未拉完），`timeout 4h` 在 merge/游标收尾前
  SIGTERM → exit=1。游标永远追不上，每周日重烧 ~3.5h 配额。
- **根因是请求形态，不是预算**：`fina_indicator` 是 `kind=full_stock, page_size=100`
  （_batch_jobs.py:100）。full_stock 按股全史拉且**不传日期窗口**（_batch.py:498-502），
  每股历史全量 ÷ 每请求 100 行 = 每股多次翻页 → 5930 只 ≈ 2.2s/只 ≈ 3.6h。
  而 99% 的行是早已落盘的历史。
- **上游约束（勿再踩）**：fina_indicator 全市场按 period/end_date/ann_date 查询被拒
  （_batch_jobs.py:78-83，kind="period" 上线过一次连续 5 轮零进度已回退）。
  但 **ts_code + start_date/end_date 逐股窗口查询可用**（income/balancesheet/cashflow
  即 kind="stock" 同款参数，正常工作）。
- **同族受害者 stk_rewards**：同为 full_stock，游标同样滞后（20261028）。
- **游标显示滞后（非数据缺口）**：income/balancesheet/cashflow 磁盘已落 20260930
  三季报 ~5599 只全量，sync_meta 仍指 2026-09-30 —— 这是 kind=stock 披露驻留钳制
  （_batch.py:816-831，游标钳到窗口起点-1）的**设计语义**，下轮窗口从当期季末重扫，
  不是 bug，本单不动它，只在验收里确认不被改坏。

## 2. 目标

1. fina_indicator 周日全量从 ~3.6h 降到 <40min，且在 `timeout 4h` 内**带 merge+游标收尾**。
2. 增量轮不丢"旧报告期新公告"修订（t210 教训：公告日新行挂旧报告期）。
3. 保留一次性全史兜底通道，语义与现状等价。
4. stk_rewards 同机制覆盖（若其上游支持窗口参数，见 §3.4 探针）。

## 3. 设计

### 3.1 表配置：新增 `windowed_full_stock` kind

BATCH_TABLES 五元组扩为支持第 6 项 `mode`，或新增 kind 字符串（实现者择一，
优先后者，改动面小）：

```
"fina_indicator": ("full_stock", {}, "end_date", None, 100, "incremental"),
```

增量模式 = 逐股请求带 `start_date/end_date` 窗口（参数形态同 kind="stock"，
_batch.py:503-505），窗口 = `[cursor - INCR_LOOKBACK_DAYS, today]`，
`INCR_LOOKBACK_DAYS` 默认 **400 天**（覆盖"旧报告期新公告"修订：年报季修订前年
数据、审计调整公告通常 ≤1 年滞后；env `ZER0SHARE_FIN_INCR_LOOKBACK` 可调）。

**为什么 400 天窗口能省时间**：每股请求从"全史÷100行/页"变成"≤2 期÷100行/页"，
翻页次数从 ~5-10 次降到 1-2 次。落盘走现有 `store.merge(keep=last)` 按 key 去重，
重叠无害。

### 3.2 全史兜底（防增量漏历史）

meta.duckdb 新增表 `full_scan_meta(table_name PK, last_full_scan DATE)`。

- 增量轮起跑时：若 `last_full_scan` 为空或距今 > `FULL_SCAN_INTERVAL_DAYS`（默认 90，
  env `ZER0SHARE_FULL_SCAN_INTERVAL_DAYS`），本轮**自动升级为全史模式**（现行为），
  成功收尾后写 last_full_scan=today。
- 提供 CLI 手动触发：`sync --table fina_indicator --full-scan`（跳过判断直接全史）。
- 首次上线：last_full_scan 为空 → 下一个周日自然走全史（即现状），从第二个周日起增量。

### 3.3 预算与收尾（结构性修复，优先级最高）

`/root/.hermes/scripts/weekly_full_zer0share.sh`：`timeout 4h` → `timeout 6h`。
脚本内注释写明不变式：**外层 timeout 必须 > budget-seconds(12600s=3.5h) + 最坏单表
merge 落盘时间**，否则 SIGTERM 抢在 merge/游标前杀掉整轮（本次事故根因之一）。

### 3.4 stk_rewards 探针（实施第一步，先做）

直连新端点试 `ts_code=000001.SZ&start_date=20250101&end_date=20261223`：
- 若返回按 end_date 窗口过滤的数据 → stk_rewards 一并切增量模式；
- 若上游忽略窗口参数返回全史 → stk_rewards 保持 full_stock 不动，DESIGN 记录结论。
探针脚本放 `scripts/probe_stk_rewards_window.py`，输出贴到看板评论。

### 3.5 明确不做

- 不改 income/balancesheet/cashflow 的 kind=stock 驻留钳制语义（§1 末，设计如此）。
- 不动 fina_indicator 的 page_size=100（上游硬上限，t213 实测）。
- 不重启 kind="period" 全市场查询（上游不可用，已证伪两次）。
- 不动 margin / etf_sh_cons（REMOVED_TABLES，摘除有因）。

## 4. 验收标准（全部满足才算完成）

1. **单测**（tests/，仿现有 _batch 测试风格）：
   a. 增量模式请求参数含 start_date/end_date 且窗口 = cursor-400d ~ today；
   b. last_full_scan 超期 → 自动升级全史；全史成功收尾后 last_full_scan 更新；
   c. `--full-scan` 强制全史；
   d. 增量 merge 后旧分区旧行不被覆盖丢列（schema 对齐回归）。
2. **全量回归**：`pytest` 全绿（现基线 638 tests，只许增不许挂）。
3. **实测（周日实跑或手动 ZER0SHARE_WEEKLY_FULL=1 干跑）**：
   - fina_indicator 增量轮 <40min 完成且 exit=0、游标推进、日志出现 merge 行；
   - 与磁盘 diff：增量轮后随机抽 20 只股 ×2 个报告期，与上游直连逐股对比行数一致。
4. **零污染自检**：不修改 settings.toml；不动其他表 kind；meta.duckdb 新表向后兼容
   （旧代码读不到 full_scan_meta 不炸）。
5. 实施留痕：看板任务 comment + git commit（引用本 DESIGN 文件名）。

## 5. 风险与回退

- 风险：400d 窗口外的远古修订漏拉 → 90 天全史兜底覆盖；两机制同时失效才会漏，
  且下游 PEAD 只用近 8 期。
- 回退：删掉配置第 6 项即回到现行为，无 schema 破坏（full_scan_meta 只增不改）。
