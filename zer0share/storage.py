import duckdb
import os
import re
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import date, datetime, timezone
from loguru import logger
from pathlib import Path


# ---------------------------------------------------------------- 日期列契约
# 为什么需要: parquet glob 扫描按**列名**推断全局 schema, 不按分区。同一列名若
# 在 A 分区是 Int64、B 分区是 String, `pl.scan_parquet('.../date=*/data.parquet')`
# 在**真物化**时炸 SchemaError —— 而 `.head(1)` / `collect_schema()` 仍然全绿
# (谓词下推只读第一个文件), 所以冒烟测试永远看不出问题。
#
# 历史缺陷 (2026-11-01 实测): match_dtypes 只在"新旧分区都存在"时对齐 dtype;
# DailyPartitionStore.write() 更是完全绕过合并直接覆盖写。而 tushare 接口本身
# 对不同表的日期列返回不一致 (repurchase/cb_basic/income 返回 object=String,
# daily/moneyflow 返回 int64), 于是**全新分区**裸落接口 dtype -> 漂移每天新增。
# 修复口径: 写入前一律把"已知日期列"收敛为字符串 'YYYYMMDD', 与既有分区多数
# 口径、以及本仓所有下游脚本的假设 (pl.col('trade_date').str.to_date) 一致。
_DATEISH = re.compile(
    r"^date$"
    r"|^[a-z0-9]+(_[a-z0-9]+)*_date$"      # ann_date / f_ann_date / conv_stop_date ...
    r"|^(ann|f_ann|float|cal|pre|list|delist|record|ex|pay|div_list|imp_ann|"
    r"first_ann|value|maturity|conv_start|conv_end|conv_stop|week|nav|pub|base|begin|"
    r"setup|in|out|exp|change|report)_date$"
    r"|^datetime$"
)
# 明确不是日期的字段: 名字里含 date/time/dt 但语义是数值或枚举。
# (实测踩坑: time_deposits 是资产负债表"定期存款"金额; trade_time_desc 是单位说明)
_NOT_A_DATE = frozenset({
    "roe_dt", "q_dt_roe", "dt_eps", "dt_netprofit_yoy", "dt_eps_yoy",
    "time_deposits", "trade_time_desc", "d_mode_desc", "d_mode",
    "trade_time", "update_time", "datetime", "time", "row_id",
})


def date_columns(df: pd.DataFrame) -> list[str]:
    """该 DataFrame 里应强制为字符串的日期列 (列名启发式, 排除已知数值列)。"""
    return [c for c in df.columns
            if c not in _NOT_A_DATE and _DATEISH.search(str(c))]


def coerce_date_dtypes(df: pd.DataFrame, cols: list[str] | None = None) -> pd.DataFrame:
    """把日期列收敛成字符串 'YYYYMMDD' —— 写入侧的硬契约。

    只在值"看起来就是日期"时才转: 8 位纯数字 (20261030) 或 YYYY-MM-DD 字符串
    或 datetime 类型。含非日期值的列保持原样, 绝不因为列名像日期就篡改业务
    数据 (宁可不转, 也不能把一列数字截成 '1234')。float 型 (20261030.0, 接口
    偶发) 先判整值再转。
    """
    cols = cols if cols is not None else date_columns(df)
    pat = re.compile(r"^\d{8}$|^\d{4}-\d{2}-\d{2}$")
    for c in cols:
        if c not in df.columns:
            continue
        s = df[c]
        # pandas 3.x: 字符串列 dtype 是 `str` / `string`, 不再是 `object` ——
        # 只判 `== "object"` 会让整段日期收敛逻辑静默失效 (实测: ISO 日期
        # "2026-10-30" 原样落盘, 分区名却是 20261030, 下游按 8 位串比对全失败)。
        if pd.api.types.is_string_dtype(s) and not pd.api.types.is_numeric_dtype(s):
            vals = [v for v in s.tolist() if v is not None and str(v).strip() != ""]
            if not vals or not all(pat.match(str(v).strip()) for v in vals):
                continue
            df[c] = [None if v is None or str(v).strip() == ""
                     else str(v).strip().replace("-", "") for v in s.tolist()]
            continue
        try:
            conv = pd.to_numeric(s, errors="coerce")
        except (TypeError, ValueError):
            conv = None
        if conv is not None:
            ok = conv.dropna()
            if len(ok) and bool(ok.mod(1).eq(0).all()) and bool(ok.between(19000101, 29991231).all()):
                df[c] = [None if pd.isna(v) else str(int(v)) for v in conv.tolist()]
                continue
        # 兜底: 真 datetime 列
        if pd.api.types.is_datetime64_any_dtype(s):
            df[c] = pd.to_datetime(s, errors="coerce").dt.strftime("%Y%m%d")
    return df


def _parse(s: str) -> date:
    s = _date_str(s)
    return date(int(s[:4]), int(s[4:6]), int(s[6:]))


def _date_str(value) -> str:
    if isinstance(value, str):
        return value
    return value.strftime("%Y%m%d")


# ---------------------------------------------------------------- 分区写入原语
# 这三块逻辑原先在 bulk.py 里 (dedup_keys / match_dtypes / _extend_partition_schema),
# 吸收 bulk 后所有 writer 都要用, 故上移到 storage 层成为共享原语。

def _is_text(dt) -> bool:
    return dt.kind in ("O", "U", "S") or pd.api.types.is_string_dtype(dt)


def _is_num(dt) -> bool:
    return dt.kind in ("i", "u", "f")


def match_dtypes(new: pd.DataFrame, old: pd.DataFrame) -> pd.DataFrame:
    """对齐新旧同名列的 dtype。

    现有文件多把 trade_date/日期列存成字符串, 而新下载数据经 clean_df 后会变成
    int64 — 直接 concat 会让同一列混着 int 与 str, 写 parquet 时报 ArrowInvalid。

    注意: 本函数只在"新旧分区都存在"时被调用。**全新分区**走的是 else 分支
    (merged = grp), dtype 取接口返回值 —— 这正是 dtype 漂移的来源 (同一天某个
    分区 Int64、另一个 String, 之后全表 glob 扫描直接 SchemaError)。故写入前
    另由 `coerce_date_dtypes` 强制日期契约, 见下。
    """
    for col in new.columns:
        if col not in old.columns:
            continue
        ao, an = old[col].dtype, new[col].dtype
        if ao == an:
            continue
        ao_text, an_text = _is_text(ao), _is_text(an)
        ao_num, an_num = _is_num(ao), _is_num(an)
        if an_num and ao_num:
            # 新列浮点而旧列整型, 且新列确有小数 → 旧列升为浮点, 否则新列降为整型
            if an.kind == "f" and ao.kind == "i" and not new[col].dropna().mod(1).eq(0).all():
                old[col] = old[col].astype(float)
            else:
                new[col] = new[col].astype(ao)
        elif an_num and ao_text:
            new[col] = new[col].map(str)  # 旧行是字符串 → 新行对齐成字符串
        elif an_text and ao_num:
            conv = pd.to_numeric(new[col], errors="coerce")
            if conv.notna().all():
                new[col] = conv
            else:
                old[col] = old[col].map(str)
    return new


_NATURAL_CODE_COLS = ("ts_code", "symbol")
# 同 (code, date) 下仍有多个实体的表: 期货持仓按会员(broker)分行, 仓单按
# 仓库/品级分行。缺了这些会退化成"每天只剩 1 行"。
_ENTITY_COLS = ("broker", "fut_name", "warehouse", "wh_id", "grade")


def partition_dedup_keys(df: pd.DataFrame, date_col: str) -> list[str]:
    """分区表业务主键。

    原实现只认 `ts_code`, 于是 fut_holding / fut_wsr / fut_weekly_detail 这类
    列名是 `symbol` 的表退化成**仅按日期去重** —— merge 到已存在分区时整分区
    塌成 1 行。实测 (2026-11-07, DailyPartitionStore 直测):

        fut_holding 形态 6 行 (2 合约 × 3 会员)
          merge#1 -> 6 行; merge#2 (重跑幂等) -> **1 行**
          带正确 keys (trade_date,symbol,broker) -> 6 行

    任何一次重跑/回补都会把该日整分区毁掉, 且日志照样报"✅ 写入", 零告警。
    修法: ①认 `symbol` 作为代码列; ②同 (code, date) 下仍有多实体的表补上
    自然键; ③实在找不出键就用**整行**作键 (整行去重永不误合并), 绝不退回
    成只按日期。
    """
    keys: list[str] = []
    code_col = next((c for c in _NATURAL_CODE_COLS if c in df.columns), None)
    if code_col is not None:
        keys.append(code_col)
        keys.extend(c for c in _ENTITY_COLS if c in df.columns)
    if date_col in df.columns:
        keys.append(date_col)
    if not keys:
        # 连日期列都没有: 整行去重, 保证不会误合并掉不同实体
        return list(df.columns)
    if code_col is None:
        # 只有日期列 (如 shibor 这类单行/日 的表) 也不该被误合并:
        # 用整行作键, 语义上等价"完全相同的行才算重复"。
        return list(df.columns)
    return keys


def _extend_partition_schema(table_dir: Path, old_cols: list[str], new_cols: list[str]) -> None:
    """给 table_dir 下既有分区补列 (新列填 None), 保持全表 schema 唯一。

    只在调用方确认新数据列是既有分区的超集时调用; 逐个分区原子替换,
    单分区失败不影响其他分区 (下次同步仍会尝试)。
    """
    import glob as _glob

    add = [c for c in new_cols if c not in old_cols]
    for fp in sorted(_glob.glob(str(table_dir / "date=*" / "data.parquet"))):
        try:
            tbl = pq.read_table(fp)
            for c in add:
                if c not in tbl.column_names:
                    tbl = tbl.append_column(pa.field(c, pa.string()),
                                            pa.array([None] * tbl.num_rows))
            tmp = fp + ".tmp"
            pq.write_table(tbl, tmp)
            os.replace(tmp, fp)
        except Exception:
            continue


class MetaStore:
    def __init__(self, db_path: Path):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(str(db_path))
        self._init_schema()

    def _init_schema(self):
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS sync_meta (
                table_name  VARCHAR PRIMARY KEY,
                last_date   DATE,
                updated_at  TIMESTAMP
            )
        """)
        # 空响应探针 (t118, 2026-11-06): 上游偶发对**有数据的交易日**回空
        # (实测 block_trade 20261102/03/04/06 磁盘 0 行, 同 token 直取 86/81/122/49 行;
        #  stock_st 20261106 磁盘 0 行直取 197 只; suspend_d 6 天同)。
        # 原实现 write_empty=True 的表把空响应直接写成"权威空分区", store.exists()
        # 让此后每轮跳过该日 -> 永久丢失且零报错 (与 t115 的残页守卫正好互补:
        # 残页守卫第一行 `df.empty -> return None` 恰好放过这种形态)。
        # 这里只记"该日连续几轮取到空", 达阈值才接受为真无数据, 计数随建表持久化,
        # 否则每轮重启都从 1 开始 -> 永远不接受、游标永远卡住。
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS empty_probe (
                table_name  VARCHAR,
                trade_date  DATE,
                attempts    INTEGER,
                updated_at  TIMESTAMP,
                PRIMARY KEY (table_name, trade_date)
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS trade_cal (
                exchange      VARCHAR,
                cal_date      DATE,
                is_open       BOOLEAN,
                pretrade_date DATE,
                PRIMARY KEY (exchange, cal_date)
            )
        """)
        # kind=stock 批量表的按股断点 (2026-11-12): 单表时长上限截断时记下
        # (窗口, 停在第几只), 下轮同窗口续传。窗口变了 (游标推进) 旧检查点
        # 自动失效 (读时比对 start/end)。
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS bulk_ckpt (
                table_name  VARCHAR PRIMARY KEY,
                win_start   DATE,
                win_end     DATE,
                pos         INTEGER,
                updated_at  TIMESTAMP
            )
        """)
        # 股级冷却 (t197-ii, 2026-11-21): 逐只 stock 表每晚固定全扫 5923 只,
        # 而单只一年只披露 4 次财报 —— 绝大多数请求注定返回 0 行, 纯属浪费
        # fair 预算。查过且 0 行的股票进入 N 天冷却 (默认 7, env
        # ZER0SHARE_STOCK_COOLDOWN_DAYS, 0=关闭), 期内直接跳过; 拿到新行的
        # 股票立即解除冷却 (披露季保持活跃)。
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS stock_cool (
                table_name   VARCHAR,
                ts_code      VARCHAR,
                cooled_until VARCHAR,
                updated_at   TIMESTAMP,
                PRIMARY KEY (table_name, ts_code)
            )
        """)
        # t372: full_stock 增量表的全史兜底记账 (上次全史日期 YYYYMMDD)。
        # 只增表不改旧表 —— 旧代码读不到 full_scan_meta 不炸 (向后兼容)。
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS full_scan_meta (
                table_name     VARCHAR PRIMARY KEY,
                last_full_scan VARCHAR,
                updated_at     TIMESTAMP
            )
        """)
        # 连续零进度轮次 (2026-11-14 t189): 整轮 success=0 且游标没动、但仍有未落盘日,
        # 就是"一个字都没推进"。etf_share_size 靠这个形态静默停更一个月 (每晚只有一行
        # INFO)。按 (表) 记连续轮次, 跨轮持久 —— 单轮偶发不算病, 连续才算。
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS zero_progress (
                table_name  VARCHAR PRIMARY KEY,
                streak      INTEGER,
                updated_at  TIMESTAMP
            )
        """)

    def get_bulk_ckpt(self, table_name: str, win_start: str, win_end: str) -> int:
        # 只按 win_start 匹配: kind=stock 的窗口 end=today() 每天在滚, 若把
        # end 也当校验条件, 检查点每晚自动过期 —— 而截断时游标不推进,
        # win_start 恰恰是整夜不变的那个量。end 仅记录用。
        row = self._conn.execute(
            "SELECT pos FROM bulk_ckpt WHERE table_name = ? AND win_start = ?",
            [table_name, _parse(win_start)]
        ).fetchone()
        return int(row[0]) if row else 0

    def set_bulk_ckpt(self, table_name: str, win_start: str, win_end: str, pos: int) -> None:
        self._conn.execute("""
            INSERT INTO bulk_ckpt (table_name, win_start, win_end, pos, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (table_name) DO UPDATE SET
                win_start = excluded.win_start,
                win_end = excluded.win_end,
                pos = excluded.pos,
                updated_at = excluded.updated_at
        """, [table_name, _parse(win_start), _parse(win_end), int(pos),
              datetime.now(timezone.utc)])

    def clear_bulk_ckpt(self, table_name: str) -> None:
        self._conn.execute("DELETE FROM bulk_ckpt WHERE table_name = ?", [table_name])

    # ---- 股级冷却 (t197-ii) ----
    def cooled_codes(self, table_name: str, ref_date: str) -> set[str]:
        """ref_date (YYYYMMDD) 仍在冷却期内的股票集合; 顺带清过期行防膨胀。"""
        self._conn.execute(
            "DELETE FROM stock_cool WHERE table_name = ? AND cooled_until < ?",
            [table_name, ref_date])
        rows = self._conn.execute(
            "SELECT ts_code FROM stock_cool WHERE table_name = ? AND cooled_until >= ?",
            [table_name, ref_date]).fetchall()
        return {r[0] for r in rows}

    def set_cool(self, table_name: str, codes, cooled_until: str) -> None:
        if not codes:
            return
        self._conn.executemany(
            "INSERT OR REPLACE INTO stock_cool (table_name, ts_code, cooled_until, updated_at) "
            "VALUES (?, ?, ?, now())",
            [[table_name, c, cooled_until] for c in codes])

    def uncool(self, table_name: str, codes) -> None:
        if not codes:
            return
        self._conn.executemany(
            "DELETE FROM stock_cool WHERE table_name = ? AND ts_code = ?",
            [[table_name, c] for c in codes])

    def get_last_date(self, table_name: str) -> str | None:
        row = self._conn.execute(
            "SELECT last_date FROM sync_meta WHERE table_name = ?",
            [table_name]
        ).fetchone()
        return row[0].strftime("%Y%m%d") if row else None

    def update_last_date(self, table_name: str, last_date: str):
        self._conn.execute("""
            INSERT INTO sync_meta (table_name, last_date, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT (table_name) DO UPDATE SET
                last_date = excluded.last_date,
                updated_at = excluded.updated_at
        """, [table_name, _parse(last_date), datetime.now(timezone.utc)])

    # ---- 空响应探针 (t118) ------------------------------------------------
    def bump_empty_attempt(self, table_name: str, trade_date: str) -> int:
        """该 (表, 日期) 连续取到空响应的轮次 +1, 返回累计值。"""
        self._conn.execute("""
            INSERT INTO empty_probe (table_name, trade_date, attempts, updated_at)
            VALUES (?, ?, 1, ?)
            ON CONFLICT (table_name, trade_date) DO UPDATE SET
                attempts = empty_probe.attempts + 1,
                updated_at = excluded.updated_at
        """, [table_name, _parse(trade_date), datetime.now(timezone.utc)])
        row = self._conn.execute(
            "SELECT attempts FROM empty_probe WHERE table_name = ? AND trade_date = ?",
            [table_name, _parse(trade_date)]
        ).fetchone()
        return int(row[0]) if row else 1

    def empty_attempts(self, table_name: str, trade_date: str) -> int:
        row = self._conn.execute(
            "SELECT attempts FROM empty_probe WHERE table_name = ? AND trade_date = ?",
            [table_name, _parse(trade_date)]
        ).fetchone()
        return int(row[0]) if row else 0

    def clear_empty_attempt(self, table_name: str, trade_date: str) -> None:
        """该日已拿到真数据 -> 清计数 (避免残留让下次空响应直接过关)。"""
        self._conn.execute(
            "DELETE FROM empty_probe WHERE table_name = ? AND trade_date = ?",
            [table_name, _parse(trade_date)]
        )

    # ---- t372: full_stock 增量表的全史兜底记账 --------------------------
    def get_full_scan(self, table_name: str) -> str | None:
        row = self._conn.execute(
            "SELECT last_full_scan FROM full_scan_meta WHERE table_name = ?",
            [table_name],
        ).fetchone()
        return row[0] if row else None

    def set_full_scan(self, table_name: str, day: str) -> None:
        self._conn.execute(
            "INSERT INTO full_scan_meta (table_name, last_full_scan, updated_at) "
            "VALUES (?, ?, now()) "
            "ON CONFLICT (table_name) DO UPDATE SET "
            "last_full_scan = excluded.last_full_scan, updated_at = now()",
            [table_name, day],
        )

    # ---- 连续零进度轮次 (t189) -------------------------------------------
    def bump_zero_progress(self, table_name: str) -> int:
        """该表连续「整轮零进度」轮次 +1, 返回累计值。"""
        self._conn.execute("""
            INSERT INTO zero_progress (table_name, streak, updated_at)
            VALUES (?, 1, ?)
            ON CONFLICT (table_name) DO UPDATE SET
                streak = zero_progress.streak + 1,
                updated_at = excluded.updated_at
        """, [table_name, datetime.now(timezone.utc)])
        row = self._conn.execute(
            "SELECT streak FROM zero_progress WHERE table_name = ?", [table_name]
        ).fetchone()
        return int(row[0]) if row else 1

    def clear_zero_progress(self, table_name: str) -> None:
        """本轮有进展 (或本来就是收敛态) -> 清零, 避免历史 streak 污染下次。"""
        self._conn.execute(
            "DELETE FROM zero_progress WHERE table_name = ?", [table_name]
        )

    def query_zero_progress(self, table_name: str) -> int:
        """当前连续零进度轮次 (无记录 -> 0)。"""
        row = self._conn.execute(
            "SELECT streak FROM zero_progress WHERE table_name = ?", [table_name]
        ).fetchone()
        return int(row[0]) if row else 0

    def __enter__(self) -> "MetaStore":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False

    def load_trade_cal_from_parquet(
        self, data_dir: Path, exchanges: list[str] | None = None
    ) -> None:
        trade_cal_dir = data_dir / "stock" / "trade_cal"
        if not trade_cal_dir.exists():
            return
        allowed_exchanges = set(exchanges) if exchanges is not None else None
        self._conn.execute("BEGIN")
        try:
            self._conn.execute("DELETE FROM trade_cal")
            for exchange_dir in sorted(trade_cal_dir.iterdir()):
                if not exchange_dir.is_dir():
                    continue
                exchange = exchange_dir.name.removeprefix("exchange=")
                if allowed_exchanges is not None and exchange not in allowed_exchanges:
                    continue
                parquet_path = exchange_dir / "data.parquet"
                if not parquet_path.exists():
                    continue
                self._conn.execute(
                    """
                    INSERT INTO trade_cal
                    SELECT
                        exchange,
                        strptime(CAST(cal_date AS VARCHAR), '%Y%m%d')::DATE AS cal_date,
                        is_open,
                        CASE
                            WHEN pretrade_date IS NULL THEN NULL
                            WHEN TRIM(CAST(pretrade_date AS VARCHAR)) = '' THEN NULL
                            ELSE strptime(CAST(pretrade_date AS VARCHAR), '%Y%m%d')::DATE
                        END AS pretrade_date
                    FROM read_parquet(?)
                    WHERE cal_date IS NOT NULL
                      AND TRIM(CAST(cal_date AS VARCHAR)) <> ''
                    """,
                    [str(parquet_path)]
                )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def get_trading_days(
        self, exchange: str, start: str, end: str
    ) -> list[str]:
        rows = self._conn.execute(
            """
            SELECT cal_date FROM trade_cal
            WHERE exchange = ?
              AND cal_date >= ?
              AND cal_date <= ?
              AND is_open = TRUE
            ORDER BY cal_date
            """,
            [exchange, _parse(start), _parse(end)]
        ).fetchall()
        return [row[0].strftime("%Y%m%d") for row in rows]

    def is_trading_day(self, exchange: str, cal_date: str) -> bool:
        """Check whether a given date is a trading day for an exchange.

        Returns True when the date is not covered by the calendar
        (conservative: don't skip syncs for dates we don't know about).
        """
        row = self._conn.execute(
            "SELECT is_open FROM trade_cal WHERE exchange = ? AND cal_date = ?",
            [exchange, _parse(cal_date)]
        ).fetchone()
        if row is None:
            return True
        return bool(row[0])

    def close(self):
        self._conn.close()


def write_universe(data_dir: Path, universe_name: str, trade_date: str, df: pd.DataFrame) -> None:
    trade_date = _date_str(trade_date)
    partition_dir = (
        data_dir / "stock" / "universe" / f"name={universe_name}" / f"date={trade_date}"
    )
    partition_dir.mkdir(parents=True, exist_ok=True)
    if "trade_date" in df.columns:
        # 与其他表保持一致：trade_date 统一存为 YYYYMMDD 字符串
        df = df.assign(
            trade_date=pd.to_datetime(df["trade_date"]).dt.strftime("%Y%m%d")
        )
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, partition_dir / "data.parquet")


def write_trade_cal(data_dir: Path, exchange: str, df: pd.DataFrame) -> None:
    partition_dir = data_dir / "stock" / "trade_cal" / f"exchange={exchange}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, partition_dir / "data.parquet")


def read_trade_cal(data_dir: Path, exchange: str) -> pd.DataFrame:
    path = data_dir / "stock" / "trade_cal" / f"exchange={exchange}" / "data.parquet"
    if not path.exists():
        return pd.DataFrame()
    return pq.read_table(path, schema=pq.read_schema(path)).to_pandas()


class DailyPartitionStore:
    """Reads and writes Parquet files partitioned by date=YYYYMMDD.

    write()  整段替换单个分区 (job 逐日写入用; 分区小, 内存无压力)
    merge()  按业务主键去重合并 + schema 对齐 + row-group 流式写 (bulk 吸收来的
             安全路径; 重跑可幂等, 不会因追加造成重复行)
    """

    def __init__(self, table_dir: Path, *, strict_dates: bool = True,
                 date_cols: list[str] | None = None):
        """strict_dates: 写入前把日期列收敛为 'YYYYMMDD' 字符串 (默认开)。

        关掉只有一个正当理由: 该目录存的不是 tushare 日期口径数据 (如 ricequant
        分钟线里 date 列语义不同)。默认开是因为**全新分区**是 dtype 漂移的唯一
        入口 —— write() 与 merge() 的 else 分支都不做任何对齐, 裸落接口 dtype。
        """
        self._dir = table_dir
        self._strict_dates = strict_dates
        self._date_cols = date_cols

    def write(self, trade_date: str, df: pd.DataFrame) -> None:
        partition_dir = self._dir / f"date={trade_date}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        if df is not None and len(df) and self._strict_dates:
            df = coerce_date_dtypes(df, self._date_cols)
        # tmp + os.replace 原子写: 与 merge() 同口径。原实现直写 data.parquet,
        # 中途中断会留下半截 parquet —— store.exists() 只判文件存在, 该分区
        # 就永久算"已落盘", 且读端抛错。
        fp = partition_dir / "data.parquet"
        tmp = partition_dir / "data.parquet.tmp"
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), tmp)
        os.replace(tmp, fp)

    def merge(
        self,
        df: pd.DataFrame,
        *,
        date_col: str = "trade_date",
        keys: list[str] | None = None,
        name: str = "",
        row_group_size: int = 1_000_000,
    ) -> int:
        """把 df 按 date_col 合并进 date=* 分区, 返回写入的分区数。

        与 write() 的差别 (也是从 bulk 吸收来的必要机制):
          1. 已存在分区: 读旧分区 → 按 keys 去重 (keep=last, 新数据覆盖旧)
             → 原子替换。整表 load 单分区即可, 单分区量级在百万行内。
          2. schema 对齐: 新数据列集与既有分区不一致时, 以既有分区 schema 为
             权威 (同表 schema 唯一), 缺失列补 null、多出列扩展既有分区。
          3. 原子替换: 先写 .tmp 再 os.replace, 旧文件读不出时跳过该分区,
             绝不覆盖坏数据。
        """
        if df is None or len(df) == 0 or date_col not in df.columns:
            logger.info(f"  ⚠️ {name or self._dir.name}: 无可写分区数据 ({date_col} 列缺失或空)")
            return 0
        keys = keys or partition_dedup_keys(df, date_col)
        if self._strict_dates:
            df = coerce_date_dtypes(df, self._date_cols)
        df = self._align_schema(df, name=name)
        dcol = df[date_col].astype(str).str.replace("-", "").str.slice(0, 8)
        wrote = rows = 0
        for d, grp in df.groupby(dcol, sort=True):
            fp = self._dir / f"date={d}" / "data.parquet"
            try:
                if fp.exists():
                    old = pq.read_table(fp).to_pandas()
                    grp = match_dtypes(grp, old)
                    merged = (
                        pd.concat([old, grp], ignore_index=True)
                        .drop_duplicates(subset=keys, keep="last")
                    )
                else:
                    merged = grp
                fp.parent.mkdir(parents=True, exist_ok=True)
                tmp = fp.with_suffix(".parquet.tmp")
                pq.write_table(
                    pa.Table.from_pandas(merged, preserve_index=False),
                    tmp,
                    row_group_size=row_group_size,
                )
                os.replace(tmp, fp)
                wrote += 1
                rows += len(merged)
            except Exception as e:
                logger.info(f"  ⚠️ {name or self._dir.name}: 分区 {d} 写入失败 {str(e)[:80]}")
        logger.info(f"  ✅ {name or self._dir.name}: {rows:,} 行 → {wrote} 个 date=* 分区 ({self._dir})")
        return wrote

    def _align_schema(self, df: pd.DataFrame, name: str = "") -> pd.DataFrame:
        """以既有分区 schema 为权威对齐新数据列集, 保证同表 schema 唯一。

        新数据是既有分区的超集 (接口新增列): 扩展既有分区并保留新列 — 否则
        新增列每批都被裁掉, 数据永久丢失。
        新数据列更少: 按既有分区补齐 (缺失列填 null), 不破坏既有分区。
        """
        import glob as _glob

        existing = sorted(_glob.glob(str(self._dir / "date=*" / "data.parquet")))
        want = None
        if existing:
            try:
                want = list(pq.ParquetFile(existing[-1]).schema_arrow.names)
            except Exception:
                want = None
        if want is None:
            return df
        new_cols = list(df.columns)
        if new_cols == want:
            return df
        extra_new = [c for c in new_cols if c not in want]
        missing_new = [c for c in want if c not in new_cols]
        if extra_new and not missing_new:
            target = want + extra_new
            logger.info(f"  🔧 {name}: 既有分区少列 {extra_new} → 扩展分区 schema (回填空值)")
            _extend_partition_schema(self._dir, want, target)
            return df[target]
        if not new_cols:
            return df
        keep = [c for c in want if c in new_cols]
        missing = [c for c in want if c not in new_cols]
        if not keep:
            return df
        out = df[keep].copy()
        for c in missing:
            out[c] = None
        logger.info(
            f"  🔧 {name}: 列集对齐分区 schema "
            f"(+{len(missing)} 缺失列填空 / -{len(new_cols) - len(keep)} 多出列裁掉)"
        )
        return out[want]

    def exists(self, trade_date: str) -> bool:
        return (self._dir / f"date={trade_date}" / "data.parquet").exists()

    def partitions(self) -> list[str]:
        """已落盘的 date=* 分区 (升序, 只算真有 data.parquet 的)。"""
        out = [p.name.split("=", 1)[1] for p in self._dir.glob("date=*")
               if (p / "data.parquet").exists()]
        return sorted(out)

    def code_count(self, trade_date: str) -> int | None:
        """该分区 distinct 代码数; 分区不存在或无代码列返回 None。

        只读一列 —— 用于「残页分区」体检, 不能整分区读进内存 (daily_kline
        单分区虽小, 但体检每轮要跑多表多日)。

        代码列 (2026-11-07): 原来硬取 ts_code, 期货两张表 (fut_holding /
        fut_wsr) 的代码列叫 `symbol`, 于是参照恒为 None -> 残页守卫对它们
        完全失效。改为依次试 ts_code / symbol。
        """
        path = self._dir / f"date={trade_date}" / "data.parquet"
        if not path.exists():
            return None
        for col_name in ("ts_code", "symbol"):
            try:
                col = pq.read_table(path, columns=[col_name]).column(col_name)
            except Exception:  # noqa: BLE001 — 该列不存在, 试下一个
                continue
            return len({c for c in col.to_pylist() if c})
        return None

    def read(self, trade_date: str) -> pd.DataFrame:
        path = self._dir / f"date={trade_date}" / "data.parquet"
        if not path.exists():
            return pd.DataFrame()
        return pq.read_table(path).to_pandas()


class SnapshotStore:
    """Reads and writes a single Parquet snapshot file."""

    def __init__(self, file_path: Path):
        self._path = file_path

    def write(self, df: pd.DataFrame) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        # 空表守卫: ci_member 曾在上游半死状态下被 0 行覆盖 (2026-11-16),
        # 非空快照只许被非空数据替换, 空结果宁可让 job 红着。
        if df is None or df.empty:
            if self._path.exists():
                try:
                    existing = pq.read_table(self._path).num_rows
                except Exception:  # noqa: BLE001
                    existing = 0
                if existing > 0:
                    raise ValueError(
                        f"拒绝用空表覆盖非空快照: {self._path} (已有 {existing} 行)")
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), self._path)

    def read(self) -> pd.DataFrame:
        if not self._path.exists():
            return pd.DataFrame()
        return pq.read_table(self._path).to_pandas()


class IndexWeightStore:
    """Reads and writes Parquet files partitioned by index_code=X/date=YYYYMMDD."""

    def __init__(self, index_weight_dir: Path):
        self._dir = index_weight_dir

    def write(self, index_code: str, trade_date: str, df: pd.DataFrame) -> None:
        partition_dir = self._dir / f"index_code={index_code}" / f"date={trade_date}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), partition_dir / "data.parquet")

    def exists(self, index_code: str, trade_date: str) -> bool:
        return (self._dir / f"index_code={index_code}" / f"date={trade_date}" / "data.parquet").exists()
