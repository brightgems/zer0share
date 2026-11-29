"""One-off: backfill index_weight for 000300.SH (t237 MFE 正式口径 Step 0)。

绕过 CLI 的原因是 `sync --table index_weight --start` 会把 start 同时套到全部
INDEX_CODES 上，把已有游标的 3 个指数从 2012 重拉。这里把模块级 INDEX_CODES
临时锁到 ["000300.SH"]，只跑这一个游标。用法 (cwd=/git/zer0share):

  .venv/bin/python scripts/backfill_index_weight_000300.py 20261001 20261031  # 冒烟
  .venv/bin/python scripts/backfill_index_weight_000300.py 20120101 20261129  # 全量
"""
import sys
from pathlib import Path

from zer0share.config import load_config
from zer0share.fetcher import TushareFetcher
from zer0share.sources import DataSources
from zer0share.storage import MetaStore
from zer0share.sync import SyncRuntime
from zer0share.trading_calendar import TradingCalendar
import zer0share.sync.index as idxmod


class _PrintNotifier:
    def send(self, message):
        print("[notify]", str(message)[:160], flush=True)

    def notify_start(self, *a, **k):
        pass

    def notify_progress(self, *a, **k):
        pass

    def notify_stage_done(self, *a, **k):
        pass


def main(start: str, end: str) -> None:
    cfg = load_config(Path("config/settings.toml"))
    meta = MetaStore(cfg.db_path)
    rt = SyncRuntime(calendar=TradingCalendar(meta), notifier=_PrintNotifier(), meta=meta)
    src = DataSources(
        tushare=TushareFetcher(cfg.tushare_token, cfg.tushare_http_url), ricequant=None
    )
    idxmod.INDEX_CODES = ["000300.SH"]
    job = next(j for j in idxmod.build_jobs(cfg, src.tushare) if j.table_name == "index_weight")
    job.run(rt, start_date=start, end_date=end)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
