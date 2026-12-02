import json
from pathlib import Path

import pandas as pd
import pytest

from downloader.config import MarketType
from downloader.storage import update_manifest, upsert_parquet


def _df(times, base=1.0):
    return pd.DataFrame({
        "time": times,
        "open": [base] * len(times),
        "high": [base + 1] * len(times),
        "low": [base - 1] * len(times),
        "close": [base] * len(times),
        "volume": [10.0] * len(times),
    })


def test_upsert_creates_year_partition(tmp_path: Path):
    df = _df([1704067200, 1704067260])
    n = upsert_parquet(tmp_path / "parquet", MarketType.SPOT, "BTCUSDT", "1m", df)
    assert n == 1
    target = tmp_path / "parquet" / "spot" / "BTCUSDT" / "1m" / "2024.parquet"
    assert target.exists()
    out = pd.read_parquet(target)
    assert list(out["time"]) == [1704067200, 1704067260]


def test_upsert_merges_dedups_and_sorts(tmp_path: Path):
    root = tmp_path / "parquet"
    upsert_parquet(root, MarketType.SPOT, "BTCUSDT", "1m", _df([1704067200, 1704067260], 1.0))
    # 覆盖 1704067260，新增更晚的 1704067320 与 1704067380
    new = _df([1704067260, 1704067380, 1704067320], 9.0)
    upsert_parquet(root, MarketType.SPOT, "BTCUSDT", "1m", new)

    out = pd.read_parquet(root / "spot" / "BTCUSDT" / "1m" / "2024.parquet")
    assert list(out["time"]) == [1704067200, 1704067260, 1704067320, 1704067380]
    assert out["time"].is_unique and out["time"].is_monotonic_increasing
    # keep="last" 覆盖旧值
    assert float(out.loc[out["time"] == 1704067260, "open"].iloc[0]) == 9.0
    assert float(out.loc[out["time"] == 1704067200, "open"].iloc[0]) == 1.0


def test_upsert_splits_years(tmp_path: Path):
    # 2024-12-31 23:59 UTC 与 2025-01-01 00:00 UTC
    times = [1735689540, 1735689600]
    n = upsert_parquet(tmp_path / "parquet", MarketType.FUTURES_UM, "BTCUSDT", "1m", _df(times))
    assert n == 2
    base = tmp_path / "parquet" / "futures_um" / "BTCUSDT" / "1m"
    assert (base / "2024.parquet").exists()
    assert (base / "2025.parquet").exists()


def test_upsert_empty_returns_zero(tmp_path: Path):
    empty = pd.DataFrame(columns=["time", "open", "high", "low", "close", "volume"])
    assert upsert_parquet(tmp_path / "parquet", MarketType.SPOT, "BTCUSDT", "1m", empty) == 0


def test_update_manifest(tmp_path: Path):
    upsert_parquet(tmp_path / "parquet", MarketType.SPOT, "BTCUSDT", "1m", _df([1704067200, 1704067260]))
    upsert_parquet(tmp_path / "parquet", MarketType.FUTURES_CM, "BTCUSD_PERP", "1d", _df([1735689600]))

    manifest = update_manifest(tmp_path)
    path = tmp_path / "manifest.json"
    assert path.exists()

    loaded = json.loads(path.read_text(encoding="utf-8"))
    assert loaded == manifest
    assert len(manifest["partitions"]) == 2

    by_symbol = {e["symbol"]: e for e in manifest["partitions"]}
    assert by_symbol["BTCUSDT"]["market"] == "spot"
    assert by_symbol["BTCUSDT"]["bar_count"] == 2
    assert by_symbol["BTCUSDT"]["min_time"] == 1704067200
    assert by_symbol["BTCUSDT"]["max_time"] == 1704067260
    assert by_symbol["BTCUSD_PERP"]["interval"] == "1d"
