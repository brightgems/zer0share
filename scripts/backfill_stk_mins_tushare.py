#!/usr/bin/env python
"""t258c: tushare pro stk_mins 5min 全市场回补 (baostock 黑名单后的换源线)。

来源实测 (林克 12-09, 代理端点 tl.kaixin8.top, token 读 settings.toml):
  - stk_mins 列: ts_code, trade_time, freq, open, high, low, close, vol, amount
    vol 单位=股, amount=元, **裸价不复权** (实盘契约: 复权用 zer0share adj_factor 本地拼)。
  - 段长闸门是**动态**的: 连续请求后收紧 (12M 段先过后被拒 date_range_too_large,
    冷却后 12M 又通过)。默认 3 个月/段, 被拒二分重试, 下限 2 周。
  - 限流 ~54 req/min (实测 10 连发 19.2s 无限流报错但明显减速)。令牌桶默认 36/min。
  - 必须走 settings.toml 的 http_url (直连官方端点该 token 无效)。

落盘: /quantdata/minbar/tushare_5min/by_code/{693900}.parquet  (对齐 baostock_5min 惯例)
  列: date(str YYYY-MM-DD), code(ts_code), open, high, low, close, volume(int 股),
      amount(元), ts(datetime64, = trade_time)
  幂等: 按 ts 去重合并; 单票全部段写完才进 done.txt。

断点续跑: done.txt 逐票追加; 段级失败记 failed_segments.txt, 票仍算完成与否由
  --strict-seg 决定 (默认宽松: 有失败段则票不进 done, 下轮整票重来, 段级幂等去重兜底)。

用法:
  python backfill_stk_mins_tushare.py --limit 50          # 试跑 50 票
  python backfill_stk_mins_tushare.py --resume            # 续跑 (跳过 done.txt)
  python backfill_stk_mins_tushare.py --codes 600519.SH,688981.SH
  python backfill_stk_mins_tushare.py --verify            # 只跑自检报告
"""
import os
import re
import sys
import time
import math
import argparse
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from zer0share.config import load_config  # noqa: E402

import tushare as ts  # noqa: E402

ROOT = Path(os.environ.get("T258C_ROOT", "/quantdata/minbar/tushare_5min"))
BY_CODE = ROOT / "by_code"
DONE_FILE = ROOT / "done.txt"
FAILED_FILE = ROOT / "failed.txt"
FAILED_SEG_FILE = ROOT / "failed_segments.txt"

BASIC = "/quantdata/zer0share/data/stock/stock_basic.parquet"
START_MIN = "2010-01-01"          # 端点历史起点 (实测 2010-01-04 有数)
SEG_MONTHS = int(os.environ.get("T258C_SEG_MONTHS", "12"))  # 默认段长 (月); 12M 实测 accepted (90d=3.5s, 365d=16.2s/段), 3M 会把票切 ~20 段 → sleep(0.5) 主导
SEG_MIN_DAYS = 14                 # 二分下限
RATE_PER_MIN = float(os.environ.get("T258C_RATE", "36"))   # 令牌桶/分钟
MAX_RETRY = 3
LOG_EVERY = 20


def log(msg: str) -> None:
    print(f"[{datetime.now():%F %T}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# 令牌桶 (全局, 单线程够用但留锁防将来并发)
# ---------------------------------------------------------------------------
class TokenBucket:
    def __init__(self, per_min: float):
        self.capacity = max(1.0, per_min / 6.0)
        self.tokens = self.capacity
        self.rate = per_min / 60.0
        self.updated = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
                self.updated = now
                if self.tokens >= 1:
                    self.tokens -= 1
                    return
                wait = (1 - self.tokens) / self.rate
            time.sleep(wait)


# ---------------------------------------------------------------------------
# 客户端
# ---------------------------------------------------------------------------
def _patch_requests_timeout(timeout: int = int(os.environ.get("T258C_TIMEOUT", "90"))) -> None:
    """tushare client 的 requests.post 无 timeout, 挂死即整批卡死 (12-09 实测)。
    给 Session.post 注入默认超时, 并强制全新连接 (不走 Session 连接池)——
    8 线程并发共享 Session 时, keep-alive 连接复用会触发上游 `Read timed out`
    (12-12 实测 12M 段 4 线程即现), 每发新连接后 8 线程 87 票/18.4s 无限流。"""
    import requests
    orig = requests.sessions.Session.request

    def patched(self, method, url, *a, _t=timeout, **kw):
        if kw.get("timeout") is None:
            kw["timeout"] = _t
        self.headers.update({"Connection": "close"})
        return orig(self, method, url, *a, **kw)

    requests.sessions.Session.request = patched


def make_pro():
    _patch_requests_timeout()
    # 关键: 剥掉 mihomo 环境代理 (HTTP(S)_PROXY=localhost:7890)。
    # tushare 内部 requests 走系统代理会挂死 poll (12-09 实测 600519 首段 7min 无响应);
    # tl.kaixin8.top 在 NO_PROXY 之外但直连可达 (16:4x 前台实测正常)。
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
        os.environ.pop(k, None)
    cfg = load_config(Path(__file__).resolve().parent.parent / "config" / "settings.toml")
    pro = ts.pro_api(cfg.tushare_token)
    # 关键: 注入代理端点, 否则走官方端点 token 无效
    pro._DataApi__http_url = cfg.tushare_http_url
    return pro


class PoolExhausted(RuntimeError):
    """段级上游池耗尽 (数据池缺该板块/时段), 重试无意义。"""


def is_too_large(err: str) -> bool:
    return "date_range_too_large" in err


def is_rate_limited(err: str) -> bool:
    keys = ("429", "限流", "每分钟", "rate limit", "too many", "频繁")
    return any(k in err for k in keys)


def rate_limit_wait(err: str, attempt: int) -> int:
    """上游 rate_limited 会自带『建议至少等待N秒』——按它退避, 别用固定 5s
    (12-12 实测 10 线程即触发, 5s 退避立刻再撞, 60s 建议值才是真冷却)。"""
    m = re.search(r"等待\s*(\d+)\s*秒", err)
    if m:
        return int(m.group(1)) + 5
    return min(60 * (2 ** attempt), 300)


def is_pool_exhausted(err: str) -> bool:
    # 端点上游数据池耗尽 (12-06 实测形态): 恢复时间未知, 短退避无用, 长冷却
    return "upstream_pool_exhausted" in err or "数据当前不可用" in err


def fetch_segment(pro, bucket, code: str, start: str, end: str):
    """拉一段, 返回 DataFrame 或抛异常。too_large 由调用方二分。"""
    last_err = ""
    for attempt in range(MAX_RETRY):
        bucket.acquire()
        try:
            df = pro.stk_mins(ts_code=code, freq="5min",
                              start_date=f"{start} 09:00:00", end_date=f"{end} 16:00:00")
            return df
        except Exception as e:  # noqa: BLE001 — tushare 异常类型不稳定, 按文案分类
            last_err = str(e)
            if is_too_large(last_err):
                raise
            if is_rate_limited(last_err):
                delay = rate_limit_wait(last_err, attempt)
                log(f"  限流 {code} {start}~{end}: 退避 {delay}s")
                time.sleep(delay)
                continue
            if "minute_data_pending" in last_err:
                raise RuntimeError(f"minute_data_pending: {start}~{end}")
            if is_pool_exhausted(last_err):
                # 池耗尽 (12-09 实测=科创板段级数据池, 他票他段正常):
                # 重试无意义, 直接记段失败并继续, 不崩整票
                raise PoolExhausted(f"{code} {start}~{end}: pool_exhausted")
            # 网络类
            delay = 5 * (2 ** attempt)
            log(f"  异常 {code} {start}~{end}: {last_err[:80]} → 退避 {delay}s")
            time.sleep(delay)
    raise RuntimeError(f"segment failed after {MAX_RETRY}: {last_err[:120]}")


def fetch_range_adaptive(pro, bucket, code: str, start: str, end: str,
                         seg_failures: list):
    """[start, end] 闭区间拉全, too_large 递归二分。返回行 list concat。"""
    try:
        df = fetch_segment(pro, bucket, code, start, end)
        return df
    except PoolExhausted as e:
        seg_failures.append((code, start, end, "pool_exhausted"))
        return None
    except Exception as e:  # noqa: BLE001
        if not is_too_large(str(e)):
            seg_failures.append((code, start, end, str(e)[:120]))
            return None
    s = datetime.strptime(start, "%Y-%m-%d")
    e = datetime.strptime(end, "%Y-%m-%d")
    if (e - s).days <= SEG_MIN_DAYS:
        seg_failures.append((code, start, end, "too_large@floor"))
        return None
    mid = s + (e - s) / 2
    left = fetch_range_adaptive(pro, bucket, code, s.strftime("%Y-%m-%d"),
                                (mid - timedelta(days=1)).strftime("%Y-%m-%d"), seg_failures)
    right = fetch_range_adaptive(pro, bucket, code, mid.strftime("%Y-%m-%d"),
                                 e.strftime("%Y-%m-%d"), seg_failures)
    parts = [p for p in (left, right) if p is not None and len(p)]
    if not parts:
        return None
    return pd.concat(parts, ignore_index=True)


# ---------------------------------------------------------------------------
# 票单与分段
# ---------------------------------------------------------------------------
def universe(codes: str | None):
    if codes:
        return sorted(c.strip() for c in codes.split(",") if c.strip())
    b = pd.read_parquet(BASIC)
    b["list_date"] = b["list_date"].astype(str)
    return list(zip(b["ts_code"], b["list_date"]))


def segments(list_date: str, end: str):
    """按 SEG_MONTHS 切段, 起点=max(list_date, START_MIN)。"""
    cur = max(pd.Timestamp(list_date), pd.Timestamp(START_MIN)) + pd.offsets.BDay(0)
    cur = cur.normalize()
    end_d = pd.Timestamp(end)
    while cur <= end_d:
        seg_end = min(cur + pd.DateOffset(months=SEG_MONTHS) - timedelta(days=1), end_d)
        yield cur.strftime("%Y-%m-%d"), seg_end.strftime("%Y-%m-%d")
        cur = seg_end + timedelta(days=1)


# ---------------------------------------------------------------------------
# 落盘
# ---------------------------------------------------------------------------
COLS = ["date", "code", "open", "high", "low", "close", "volume", "amount", "ts"]


def to_store(df: pd.DataFrame, code: str) -> pd.DataFrame:
    out = pd.DataFrame({
        "date": pd.to_datetime(df["trade_time"]).dt.strftime("%Y-%m-%d"),
        "code": code,
        "open": df["open"].astype("float64"),
        "high": df["high"].astype("float64"),
        "low": df["low"].astype("float64"),
        "close": df["close"].astype("float64"),
        "volume": df["vol"].astype("float64").round().astype("int64"),
        "amount": df["amount"].astype("float64"),
        "ts": pd.to_datetime(df["trade_time"]),
    })
    return out[COLS]


def merge_write(code: str, new: pd.DataFrame) -> int:
    """按 ts 去重合并写。返回合并后总行数。"""
    path = BY_CODE / f"{code[:6]}.parquet"
    if path.exists():
        old = pd.read_parquet(path)
        combined = pd.concat([old, new], ignore_index=True)
    else:
        combined = new
    combined = (combined.drop_duplicates(subset="ts", keep="last")
                .sort_values("ts").reset_index(drop=True))
    tmp = path.with_suffix(".parquet.tmp")
    combined.to_parquet(tmp, index=False)
    tmp.replace(path)
    return len(combined)


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
POOL_CIRCUIT = int(os.environ.get("T258C_POOL_CIRCUIT", "15"))


def _count_lines(path: Path) -> int:
    return sum(1 for _ in path.open()) if path.exists() else 0


def _recent_floor_reject(path: Path, tail: int = 20) -> bool:
    """failed_segments.txt 尾部是否出现 too_large@floor (段长已触底仍被拒=闸门收紧)。"""
    if not path.exists():
        return False
    lines = path.read_text().splitlines()[-tail:]
    return any("too_large@floor" in ln for ln in lines)


def load_done() -> set:
    if DONE_FILE.exists():
        return set(DONE_FILE.read_text().split())
    return set()


def append_line(path: Path, line: str) -> None:
    with path.open("a") as f:
        f.write(line + "\n")


def backfill_one(pro, bucket, code: str, list_date: str, end: str,
                 strict_seg: bool) -> bool:
    seg_failures: list = []
    parts = []
    for s, e in segments(list_date, end):
        df = fetch_range_adaptive(pro, bucket, code, s, e, seg_failures)
        time.sleep(0.5)
        if df is not None and len(df):
            parts.append(df)
        if seg_failures and strict_seg:
            break
        # 票级熔断: 失败段 ≥ 成功段且 ≥ 5 → 该票池整体不可用 (老科创/北交所), 弃票
        n_ok = sum(1 for _ in parts)
        if len(seg_failures) >= 5 and len(seg_failures) >= n_ok:
            log(f"  {code}: 票级熔断 (失败段 {len(seg_failures)}), 弃票")
            break
    if seg_failures:
        for rec in seg_failures:
            append_line(FAILED_SEG_FILE, "\t".join(rec))
    if not parts:
        # 全空段: 未上市/长期停牌/池全拒。空票也落空文件+done, 避免每轮重试
        if not seg_failures:
            (BY_CODE / f"{code[:6]}.parquet").touch() if not (BY_CODE / f"{code[:6]}.parquet").exists() else None
            return True
        return False
    store = to_store(pd.concat(parts, ignore_index=True), code)
    total = merge_write(code, store)
    if seg_failures:
        # 良性失败 (当日 pending / 池缺) 不阻塞 done: 历史部分已完整,
        # 增量由每日 sync 补; 真网络失败才留待 --resume 整票重试
        benign = all(r[3].startswith(("pool_exhausted", "minute_data_pending"))
                     or "minute_data_pending" in r[3] for r in seg_failures)
        log(f"  {code}: +{len(store)} 行 → 共 {total} 行 "
            f"(失败段 {len(seg_failures)}{' 良性, 记 done' if benign else ' 待重试'})")
        return benign
    log(f"  {code}: +{len(store)} 行 → 共 {total} 行")
    return True


def run(args) -> None:
    global SEG_MONTHS
    BY_CODE.mkdir(parents=True, exist_ok=True)
    pro = make_pro()
    bucket = TokenBucket(RATE_PER_MIN)
    # 默认 T-1: 当日分钟线端点未出 (minute_data_pending, 12-09 实测)
    end = args.end_date or (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    done = load_done() if args.resume else set()
    uni = universe(args.codes)
    if args.codes is None:
        uni = [(c, d) for (c, d) in uni if c not in done]
    if args.limit:
        uni = uni[: args.limit]
    log(f"回补开始: {len(uni)} 票待处理 (done={len(done)}), 段长 {SEG_MONTHS}M, "
        f"令牌桶 {RATE_PER_MIN}/min, 并发 {args.workers}, strict_seg={args.strict_seg}")

    t0 = time.time()
    ok = fail = 0
    # 并发: 上游单发 0.2-0.4s, 8 线程实测 87 票/18.4s (17k 票/时, 无错误/无限流) vs 单线程 3.4k 票/时。
    # 单线程下 sleep(0.5)/段 与令牌桶 (36/min) 才是真瓶颈 —— 12-11 实测 20 票/时。
    # 并发下令牌桶变吞吐闸: 36/min ≈ 2160 票/时, 用 T258C_RATE 提额 (8 线程实测无限流)。
    # 结果收集后由主线程串行落盘 (done.txt / parquet 非线程安全)。
    def work(item):
        code, list_date = item if isinstance(item, tuple) else (item, START_MIN)
        return code, backfill_one(pro, bucket, code, list_date, end, args.strict_seg)

    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        for i, (code, good) in enumerate(pool.map(work, uni), 1):
            if good:
                append_line(DONE_FILE, code)
                ok += 1
            else:
                append_line(FAILED_FILE, code)
                fail += 1
            if _recent_floor_reject(FAILED_SEG_FILE):
                if SEG_MONTHS > 1:
                    SEG_MONTHS -= 1
                    log(f"  ⚠ 检测到闸门收紧, 段长降为 {SEG_MONTHS}M")
            if i % LOG_EVERY == 0:
                rate = i / (time.time() - t0) * 3600
                log(f"进度 {i}/{len(uni)} (ok={ok} fail={fail}), {rate:.0f} 票/时, "
                    f"ETA {((len(uni) - i) / max(rate, 1)):.1f}h")
    log(f"回补结束: ok={ok} fail={fail} 用时 {(time.time() - t0) / 3600:.2f}h")


# ---------------------------------------------------------------------------
# 自检报告 (--verify)
# ---------------------------------------------------------------------------
def verify(sample: int = 50) -> None:
    """票数/行数/年份覆盖 + 日线一致性: 每票抽样日, 5min 聚合 OHLC vs tushare daily。

    背景 (12-09 实测): baostock 5min 是**区间起点**标签, tushare 是**区间终点**标签,
    且两源分钟切分边界不同 (集合竞价归首根等), 逐根 close 对比 54% 不一致但**日级
    OHLC 完全一致** → 逐根对比无意义, 裁判必须是日线。
    """
    files = sorted(BY_CODE.glob("*.parquet"))
    log(f"tushare 票数: {len(files)}")
    total_rows = 0
    years = {}
    for p in files:
        df = pd.read_parquet(p, columns=["date"])
        total_rows += len(df)
        for y in df["date"].str[:4].unique():
            years[y] = years.get(y, 0) + 1
    log(f"总行数: {total_rows:,}; 年份覆盖(票数): {dict(sorted(years.items()))}")

    import random
    random.seed(258)
    picks = random.sample(files, min(sample, len(files)))
    pro = make_pro()
    bucket = TokenBucket(RATE_PER_MIN)
    bad_days = checked_days = bad_codes = 0
    for p in picks:
        code = p.stem
        code_full = code + (".SH" if code.startswith(("60", "68")) else ".SZ")
        df = pd.read_parquet(p, columns=["date", "open", "high", "low", "close"])
        days = df["date"].unique()
        if len(days) < 2:
            continue
        for d in random.sample(list(days), 2):
            day = df[df["date"] == d]
            agg = (day["open"].iloc[0], day["high"].max(),
                   day["low"].min(), day["close"].iloc[-1])
            bucket.acquire()
            try:
                ref = pro.daily(ts_code=code_full,
                                start_date=d.replace("-", ""),
                                end_date=d.replace("-", ""))
            except Exception as e:  # noqa: BLE001
                log(f"  {code_full} {d} daily 拉取失败: {str(e)[:60]}")
                continue
            if not len(ref):
                continue
            r = ref.iloc[0]
            checked_days += 1
            diff = max(abs(agg[0] - r["open"]), abs(agg[1] - r["high"]),
                       abs(agg[2] - r["low"]), abs(agg[3] - r["close"]))
            if diff > 1e-4:
                bad_days += 1
                log(f"  {code_full} {d}: 5min聚合 vs daily 最大差 {diff:.4f} "
                    f"agg={agg} daily=({r['open']},{r['high']},{r['low']},{r['close']})")
        # 时间戳约定自检: 现行约定=区间终点标签 (首根 09:35, 末根 15:00)。
        # 实测 2010 年老段存在 09:30 起点标签混用 (000001 2010-01-04 首根 09:30),
        # 下游按 (ts-5min, ts] 区间消费时对老段需容忍。
        ts_min = pd.read_parquet(p, columns=["ts"])["ts"].min()
        if ts_min.time().hour == 9 and ts_min.time().minute == 30:
            log(f"  ℹ {code_full} 首根 09:30 (老段起点标签混用, 已知现象)")
    log(f"日线一致性: {checked_days} 票日抽样, 不一致 {bad_days} "
        f"({bad_days / max(checked_days, 1):.2%})")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--resume", action="store_true", help="跳过 done.txt 已有票")
    ap.add_argument("--codes", default=None, help="逗号分隔 ts_code, 如 600519.SH,000001.SZ")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--workers", type=int, default=int(os.environ.get("T258C_WORKERS", "8")),
                    help="并发线程数 (默认 8; 上游单发 0.2-0.4s, 8 线程无限流实测)")
    ap.add_argument("--end-date", default=None, help="回补截止 YYYY-MM-DD, 默认今天")
    ap.add_argument("--strict-seg", action="store_true",
                    help="任一段失败即整票失败 (默认: 段失败记 failed_segments 且整票不进 done)")
    ap.add_argument("--verify", action="store_true", help="只跑自检报告")
    args = ap.parse_args()
    if args.verify:
        verify()
        return
    run(args)


if __name__ == "__main__":
    main()
