from enum import Enum


class MarketType(str, Enum):
    SPOT = "spot"
    FUTURES_UM = "futures_um"
    FUTURES_CM = "futures_cm"


MARKET_URL_PREFIX = {
    MarketType.SPOT: "spot",
    MarketType.FUTURES_UM: "futures/um",
    MarketType.FUTURES_CM: "futures/cm",
}

BASE_VISION_URL = "https://data.binance.vision/data"
VALID_INTERVALS = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w", "1mo"}

DEFAULT_CONCURRENCY = 8
DEFAULT_OUT_DIR = "./data"
DEFAULT_MANIFEST_NAME = "manifest.json"
