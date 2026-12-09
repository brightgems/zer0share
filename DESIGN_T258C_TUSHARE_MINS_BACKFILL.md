# DESIGN_T258C：zer0share 合并上游 + tushare pro stk_mins 换源补分钟线

日期：2026-12-09 | 决策人：乔治 | 规格：林克 | 实施：Cline

## 0. 背景与动因
- t258b（baostock by_code 5min 回补）2427/5577（43.5%）后，baostock 账号级黑名单
  （`黑名单用户，请与管理员联系` ×59 → NET_DEGRADED abort）。**relogin 无效**（与 t274b
  会话死亡不同源），by_code 回补冻结。
- 乔治拍板换源：① zer0share 先与上游主分支合并；② 用 tushare pro 补分钟线。

## 1. 已核实事实（林克 12-09 实测，勿再猜）
1. **上游仓库是 `zer0quant/zer0share`**（GitHub 搜索唯一命中，描述=Tushare Pro→Parquet→DuckDB
   管道）。乔治口述的 `Zer0share/zer0share` API 404 不存在。本地 `/git/zer0share`
   origin=brightgems/zer0share（fork），当前分支 `feat/tushare-proxy-url`，工作区干净。
2. **上游 main 最后推送 2026-11-07**。分叉后：上游独有 10 提交，本地独有 69 提交。
3. **「合并会自动删除 ricequant」不准确**：上游 11-07 重构把数据源代码移进
   `sources/`+`sync/`、删了顶层 `fetcher.py`（modify/delete 冲突），但上游树里
   ricequant 文件仍在（`scripts/sync_ricequant_history.py`、`tests/test_ricequant_*`、
   `docs/guides/ricequant*`）。本地另有 `zer0share/rq_api.py`、`zer0share/query/ricequant.py`、
   `zer0share/ricequant_history.py` 等。
4. **试合并冲突面**（`git merge --no-commit` 已 abort，仓库无损，HEAD=e3cc6eb）：
   README.md、tests/test_fetcher.py、zer0share/fetcher.py（modify/delete）、
   zer0share/sync/_jobs.py、sync/calendar.py、sync/index.py 等。
5. **tushare pro stk_mins 经代理端点可用**（config/settings.toml `[tushare] http_url=
   https://tl.kaixin8.top/tushare/sdk`，token 前缀 tsr_）：
   - 直连官方端点该 token 无效（「token不对」）——**必须走 settings.toml 的 http_url**。
   - 5min 历史可回溯到 **2010 年**（2010-01-04 有数）。
   - 单票 3 个月段 = 3120 行正常返回；日期段过大报 `date_range_too_large`，需分段。
   - 全市场按日拉取报 `invalid_params`（该端点不支持 ts_code 空的全市场模式）→
     **只能逐票拉**。
   - 限流实测 ~54 req/min（8 请求 8.8s 无限流），单次 3 月段 ≈ 1.1s。
   - 全市场 5577 票 × 5 年（2021-2026，12 段/票）≈ 67k 请求 ≈ **21h**（保守，含退避）。

## 2. 范围（两阶段，顺序执行）
### 阶段 A：zer0share 合并上游
1. 从 `feat/tushare-proxy-url` 拉 `merge/upstream-zer0quant` 分支。
2. `git merge upstream/main`，冲突解决原则：
   - **上游重构结构优先**（sources/、sync/ 目录布局，fetcher.py 删除→本地对 fetcher.py
     的改动移植到上游新位置 `zer0share/sources/tushare*.py`）。
   - **本地生产功能一个不能丢**：tushare 代理 http_url、sync --exclude、翻页护栏、
     index_weight 000300、patient 补漏脚本、settings.toml 加载路径。
   - README/文档冲突：本地内容并入上游新结构。
3. ricequant：**本合并不动 ricequant 代码**（上游没删，我们也不删）。若乔治后续明确
   要下线 ricequant，另立任务，验收=全仓 `grep -rE "rqdatac|ricequant" zer0share/` 零引用
   + 调度器无 ricequant job + 现有 parquet 数据保留。
4. 验收：`pytest tests/ -x` 全绿；`python main.py sync --dry-run`（或等价 CLI）能出
   当日同步计划；生产 cron（zer0share_snapshot_sync.sh 等）干跑无 ImportError。
   合并提交推 origin，**不直接动 main/feat 分支**。

### 阶段 B：tushare stk_mins 5min 全市场回补脚本
新脚本 `/git/zer0share/scripts/backfill_stk_mins_tushare.py`：
1. 配置：token/http_url 一律读 `config/settings.toml`，**禁止硬编码 token**；
   设 `pro._DataApi__http_url` 或等价注入，确保不走官方端点。
2. 票单：`trade_cal` + 现有 `daily_kline` 并集全 A（含退市，约 5577），断点续跑用
   done-list 文件（对齐 t258b 习惯）。
3. 分段：每票按 **3 个月一段**（防 date_range_too_large），freq=5min。
4. 限流：全局 ~40 req/min 令牌桶（实测 54，留余量）；`429/限流/网络` 指数退避
   5→10→30s，3 次失败记 failed.txt 继续下一票，**不许整批崩**（t274b 教训）。
5. 落盘：`/quantdata/zer0share/data/stock/min5_tushare/ts_code=XXXXXX.parquet`
   （或对齐仓内 minbar 分区惯例，实施时以现有 storage.py 约定为准）；列
   ts_code,trade_time,open,high,low,close,vol,amount；**裸价不复权**（实盘契约：
   下单口径换 daily_raw，勿再乘系数）。
6. 幂等：重跑跳过已有票；单票写完才进 done-list。
7. 自检报告：完成后输出 票数/行数/年份覆盖/与 minbar 免费线重叠段收盘价一致性
   抽样（≥50 票，容差 1e-4）。
8. 运行：nohup 夜间+白天均可（代理端点无 baostock 白天限流问题），cron 可选。

### 非目标
- 不动 baostock 已回补的 2427 票数据（保留，tushare 全量跑完后做覆盖对比再定去留）。
- 不做 1min（先 5min；1min 权限另行探测）。
- 不动 t258 免费线 `minbar/stock/5min` 采集 cron。

## 3. 验收（林克独立复验，不采信自报）
- A：pytest 全绿 + 生产 sync 干跑 + 本地 69 提交功能抽查（代理 URL、--exclude、
  翻页护栏、000300）逐项在位。
- B：抽 3 票（含 1 票 2015 前老票、1 票科创板 688）核对行数≈交易日×48、
  与 minbar 重叠日 close 一致；断网/杀进程重启后 done-list 续跑正确；
  与 t258b 已补票重叠段一致性抽样报告。

## 4. 风险
- 代理端点（tl.kaixin8.top）是单点：若它也限流/收费变更，脚本必须把失败分类落盘，
  别静默。
- 上游重构后 settings 加载路径可能改名（config.py 里 `tushare_http_url` 字段已存在，
  合并时以本地生产配置为准）。
