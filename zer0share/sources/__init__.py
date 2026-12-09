from __future__ import annotations

from dataclasses import dataclass

from zer0share.sources.tushare import TushareFetcher


@dataclass(frozen=True)
class DataSources:
    tushare: TushareFetcher


__all__ = ["DataSources", "TushareFetcher"]
