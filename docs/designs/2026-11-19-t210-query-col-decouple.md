# t210 DESIGN — 查询键与分区键解耦（dividend / stk_managers / stk_rewards 停更修复）

日期：2026-11-19 ｜ 状态：**待 George 审** ｜ 实施：林克（授权内）或 opencode

## 1. 现象与根因（已实测定案，非猜测）

2026-11-18 起 sync 报表 `完成34/失败13`，dividend / stk_rewards / stk_managers 连续零进度。

直连主端点 tl.kaixin8.top 逐参数探针（2026-11-19 实测，脚本 scratch/probe_t210.py）：

| 探针 | 结果 | 含义 |
|---|---|---|
| `dividend(ann_date='20261118')` | **12 行**，样本 `end_date=20260930` | 上游按公告日有数；公告挂在**旧报告期**下 |
| `dividend(ts_code, start=20261028, end=20261118)` | 0 行（03:00 巡检已证） | 窗口过滤的是 **end_date（报告期）**，窗口内没有任何报告期 |
| `dividend(period='20260930')` | `upstream_pool_exhausted` | period 全市场模式不可用 |
| `stk_managers(ann_date='20261118')` | **40 行**（无 end_date 列） | 全市场按公告日可用 |
| `stk_rewards(ann_date=…)` / 无参 | `upstream_pool_exhausted` | 全市场模式不可用，只能按股 |

**根因一句话**：这三张表上游"新数据的到达键"是 `ann_date`（公告日），而我们的 kind=stock
窗口取数"过滤键"是 `end_date`（报告期）。两个键错开 → 窗口 `[游标, today]` 内不含任何
报告期 → 恒 0 行 → 游标不推进 → 静默冻结（t201"空结果不计失败"把它包装成完成）。

`_batch.py` 还有第二层耦合：`store.merge(df, date_col=self.date_col)` —— **查询列兼任
分区列**。所以不能简单把 dividend 改成 `kind="date", date_col="ann_date"`，那样会按
ann_date 建分区，破坏既有 `end_date` 分区约定（全库消费方在读 `end_date=20260930` 这类分区）。

## 2. 修法（最小侵入，三处改动）

### 2.1 `_batch.py`：解耦查询列与分区列
`BatchSyncJob.__init__` 新增 `partition_col: str | None = None`（默认 `None` → 取 `date_col`，
全部既有表行为不变）：
- 取数仍用 `{self.date_col: d}`（现有代码不动）；
- 落盘改为 `store.merge(merged, date_col=self.partition_col, ...)`（两处：L382、L746）；
- **幂等跳过逻辑必须旁路**：kind=date 的 `todo = [d for d in days if not store.exists(d)]`
  在 `partition_col != date_col` 时禁用（ann_date 20261118 不是分区，但 ann_date=20260930
  撞上既有分区会被**跳过 → 丢当天公告**）。改为窗口内全量逐日拉（每天 1 请求、几十行，成本可忽略）。
- 零进度判据不变：游标按 date_col（公告日）域推进，空日返回 0 行不算失败（t201 语义）。

### 2.2 `_batch_jobs.py` 登记表
```python
"dividend":     ("date",   {"date_col": "ann_date", "partition_col": "end_date"}),   # 探针 ✓ 12~63 行/天
"stk_managers": ("date",   {"date_col": "ann_date"}),                                # 探针 ✓ 40 行/天，顺带根治 minute_upstream_busy（1 请求/天替代 5924 次/轮）
"stk_rewards":  暂维持 stock，见 2.3
```
游标域切换：dividend 现游标数值恰在 ann_date 域同域可续（20261028 → 从 20261029 续拉，
正好接上缺口）；若数值域不匹配则发布时用 `--start-date 20261029` 一次性重放。

### 2.3 stk_rewards（无全市场模式；11-19 探针后直接定案）
11-19 追加探针：`stk_rewards(ts_code=000001.SZ, period='20260930')` 返 1428 行
**= 无窗口全量 1428 行 → period 参数被上游忽略**；`窗口含未来 20260901~20271231` 返 0
（窗口确实按 end_date 过滤，但该股近期无落在窗口内的报告期）。
⇒ 唯一可行：**每周一次按股全量刷新**（不传日期参数，每只 1 请求 ≈1428 行全史，merge upsert 覆盖）：
5924 只 × ~2.5s ÷ 6 workers ≈ 41 分钟/轮，挂周日窗口跑（与 16:00 日更错峰）。
日更名单摘除，避免每天 0 行假失败；报表加显式 SKIP 注明"weekly full-refresh"。

## 3. 验收标准（全部机器可查）
1. 发布后首轮：`dividend` 全库 `max(ann_date) ≥ 昨天`；20261029 以来每个公告日均有请求记录。
2. `stk_managers` 同 1；且 20261029~发布日之间的公告日分区行数 > 0。
3. 既有分区零破坏：`end_date=20260930` 分区行数只增不减；分区目录结构不变。
4. sync 报表：这三表不再出现在"零进度"名单；若走 2.3-2/3，报表含显式 SKIP 原因。
5. 回归：任选一张既有 kind=date 表（daily_kline）游标与行数逐位不变（partition_col 默认路径）。
6. 投产后看板 t210 comment 记录变更 + 代码 commit + 零污染自检（常驻授权流程）。

## 4. 风险与回退
- 上游 ann_date 全市场模式偶发 pool_exhausted → 已有网络类退避重试覆盖；连续失败走既有告警。
- 回退 = 登记表改回 `("stock", ...)` 一行 revert，分区数据无污染（merge 幂等 upsert）。
- 不做的事：不追认历史 200 轮其他表的静默缺口（另案）；不动 income/balancesheet（kind=stock
  对它们是"窗口内含报告期"的正常形态，t201 报表显示它们在推进）。

## 5. 工作量
_batch.py 约 ±15 行、登记表 ±3 行、回归脚本复用现有单测；含探针与验收约半天。
