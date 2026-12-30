"""M1 research market-data pipeline (A-share daily bars; research only, no trading)."""

from .contract import ADJUST_MODES, MarketDataProvider, ProviderError

__all__ = ["ADJUST_MODES", "MarketDataProvider", "ProviderError"]
