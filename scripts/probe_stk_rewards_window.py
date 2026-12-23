"""t372 §3.4 探针: stk_rewards 上游是否支持 ts_code + start_date/end_date 窗口。

判定: 取一只高管奖励记录多的股票, 分别请求
  A) 全史 (只传 ts_code)
  B) 窗口 (ts_code + start_date=20250101 + end_date=20261223)
若 B 的行数 < A 且 B 的 end_date 全部落在窗口内 → 上游按窗口过滤生效,
stk_rewards 可切增量模式; 若 B == A (行数相同/窗口外行仍在) → 上游忽略
窗口参数, stk_rewards 保持 full_stock 全史不动 (DESIGN §3.4 记录结论)。

用法: conda run -n quant python scripts/probe_stk_rewards_window.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zer0share.config import load_config  # noqa: E402
from zer0share.sources.tushare import TushareFetcher  # noqa: E402

CODE = "000001.SZ"
WIN = ("20250101", "20261223")


def main() -> int:
    cfg = load_config()
    pro = TushareFetcher(cfg.tushare_token, cfg.tushare_http_url)._pro

    full = pro.stk_rewards(ts_code=CODE)
    win = pro.stk_rewards(ts_code=CODE, start_date=WIN[0], end_date=WIN[1])

    print(f"A) 全史 ts_code={CODE}: {len(full)} 行")
    if len(full):
        print(f"   end_date 范围: {full['end_date'].min()} ~ {full['end_date'].max()}")
    print(f"B) 窗口 {WIN[0]}~{WIN[1]}: {len(win)} 行")
    if len(win):
        in_win = win[(win["end_date"] >= WIN[0]) & (win["end_date"] <= WIN[1])]
        print(f"   end_date 范围: {win['end_date'].min()} ~ {win['end_date'].max()}")
        print(f"   窗口内行数: {len(in_win)} / {len(win)}")
        filtered = len(win) < len(full) and len(in_win) == len(win)
    else:
        filtered = len(win) < len(full)

    print()
    if filtered and len(win) > 0:
        print("结论: 上游按 start_date/end_date 过滤 end_date 生效 "
              "→ stk_rewards 可切增量模式")
    else:
        print("结论: 窗口请求未取到有效子集 (0 行或全史原样返回) "
              "→ stk_rewards 保持 full_stock 全史, 不切增量")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
