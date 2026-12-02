from datetime import datetime, timezone
from pathlib import Path

import httpx
import pandas as pd

from .config import MarketType
from .parser import OUTPUT_COLUMNS, OUTPUT_DTYPES

REST_URLS = {
    MarketType.SPOT: "https://api.binance.com/api/v3/klines",
    MarketType.FUTURES_UM: "https://fapi.binance.com/fapi/v1/klines",
    MarketType.FUTURES_CM: "https://dapi.binance.com/dapi/v1/klines",
}

LIMIT = 1000


def _last_local_time(parquet_root: Path, market: MarketType, symbol: str, interval: str) -> int | None:
    target_dir = parquet_root / market.value / symbol / interval
    files = sorted(target_dir.glob("*.parquet"))
    if not files:
        return None
    df = pd.read_parquet(files[-1], columns=["time"])
    return int(df["time"].max()) if not df.empty else None


def _row_to_dict(row: list) -> dict:
    return {
        "time": int(row[0]) // 1000,
        "open": float(row[1]),
        "high": float(row[2]),
        "low": float(row[3]),
        "close": float(row[4]),
        "volume": float(row[5]),
    }


async def fill_gap(
    parquet_root: Path,
    market: MarketType,
    symbol: str,
    interval: str,
    client: httpx.AsyncClient | None = None,
    now_ms: int | None = None,
) -> pd.DataFrame:
    """从本地最大 time 之后拉取当日未归档数据。"""
    if now_ms is None:
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    last = _last_local_time(parquet_root, market, symbol, interval)
    start_ms = (last + 1) * 1000 if last is not None else None
    if start_ms is None:
        # 无本地数据时，从 24 小时前开始补齐
        start_ms = now_ms - 24 * 3600 * 1000

    own_client = client is None
    if own_client:
        client = httpx.AsyncClient(timeout=30.0, follow_redirects=True)

    rows: list[dict] = []
    try:
        while start_ms < now_ms:
            resp = await client.get(
                REST_URLS[market],
                params={
                    "symbol": symbol,
                    "interval": interval,
                    "startTime": start_ms,
                    "endTime": now_ms,
                    "limit": LIMIT,
                },
            )
            resp.raise_for_status()
            batch = resp.json()
            if not batch:
                break
            rows.extend(_row_to_dict(r) for r in batch)
            if len(batch) < LIMIT:
                break
            start_ms = int(batch[-1][0]) + 1
    finally:
        if own_client:
            await client.aclose()

    if not rows:
        return pd.DataFrame({c: pd.Series(dtype=t) for c, t in OUTPUT_DTYPES.items()})
    return pd.DataFrame(rows).astype(OUTPUT_DTYPES)[OUTPUT_COLUMNS]
