"""对全部 stock 分区表跑 dtype 收敛, 但跳过正在被 backfill 重写的 share_float。

fix_zer0share_dtype_drift.py 的 --only 只能过滤顶层子目录, 无法逐表排除;
本驱动直接复用它的 scan_table/fix_one, 逻辑零复制。跑完 share_float 后再单独补它。
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fix_zer0share_dtype_drift import ROOT, fix_one, scan_table  # noqa: E402

SKIP = set((os.environ.get("SKIP_TABLES") or "").split(",")) - {""}

base_root = os.environ.get("ROOT_OVERRIDE", ROOT)
subs = [s for s in sorted(os.listdir(base_root))
        if os.path.isdir(f"{base_root}/{s}")]
t0 = time.time()
tot = fixed = err = 0
for sub in subs:
  base = f"{base_root}/{sub}"
  for tbl in sorted(os.listdir(base)):
    td = f"{base}/{tbl}"
    if not os.path.isdir(td) or tbl in SKIP:
        continue
    try:
        bad, canon = scan_table(td)
    except Exception as e:
        print(f"skip {tbl}: {str(e)[:80]}", flush=True)
        continue
    if not bad:
        continue
    nfix = 0
    for f, diff in bad:
        tot += 1
        if "__err__" in diff:
            err += 1
            continue
        try:
            r = fix_one(f, canon, apply=True)
            nfix += int(r["changed"])
        except Exception as e:
            err += 1
            print(f"  ERR {f}: {str(e)[:120]}", flush=True)
    fixed += nfix
    print(f"{tbl:22s} bad={len(bad):5d} fixed={nfix:5d} t={time.time()-t0:.0f}s", flush=True)
print(f"DONE scanned={tot} fixed={fixed} err={err} elapsed={time.time()-t0:.0f}s")
