import json
import os
from pathlib import Path

import duckdb
import pandas as pd

from .config import DEFAULT_MANIFEST_NAME, MarketType
from .parser import OUTPUT_COLUMNS, OUTPUT_DTYPES


def _year_partition_dir(parquet_root: Path, market: MarketType, symbol: str, interval: str) -> Path:
    return parquet_root / market.value / symbol / interval


def upsert_parquet(
    parquet_root: Path,
    market: MarketType,
    symbol: str,
    interval: str,
    df: pd.DataFrame,
) -> int:
    """按年份合并写入 Parquet，返回写入的年份分区数量。"""
    if df.empty:
        return 0

    df = df.astype(OUTPUT_DTYPES)[OUTPUT_COLUMNS]
    years = pd.to_datetime(df["time"], unit="s", utc=True).dt.year
    target_dir = _year_partition_dir(parquet_root, market, symbol, interval)
    target_dir.mkdir(parents=True, exist_ok=True)

    written = 0
    for year, group in df.groupby(years, sort=True):
        target = target_dir / f"{int(year)}.parquet"
        if target.exists():
            existing = pd.read_parquet(target)
            combined = pd.concat([existing, group], ignore_index=True)
        else:
            combined = group.copy()

        combined = (
            combined.astype(OUTPUT_DTYPES)[OUTPUT_COLUMNS]
            .drop_duplicates(subset=["time"], keep="last")
            .sort_values("time")
            .reset_index(drop=True)
        )
        assert combined["time"].is_monotonic_increasing and combined["time"].is_unique
        assert (combined["time"] < 10**11).all()

        tmp = target.with_suffix(".parquet.tmp")
        combined.to_parquet(tmp, compression="snappy", index=False)
        os.replace(tmp, target)
        written += 1

    return written


def update_manifest(out_dir: Path) -> dict:
    """用 DuckDB 扫描所有 Parquet 分区，生成 manifest.json。"""
    parquet_root = out_dir / "parquet"
    glob_path = str(parquet_root / "**" / "*.parquet")

    con = duckdb.connect()
    try:
        rows = con.execute(
            """
            SELECT
                filename,
                min(time) AS min_time,
                max(time) AS max_time,
                count(*) AS bar_count
            FROM read_parquet(?, filename=true)
            GROUP BY filename
            """,
            [glob_path],
        ).fetchall()
    except duckdb.IOException:
        rows = []
    finally:
        con.close()

    # 目录结构为 parquet/{market}/{symbol}/{interval}/{YYYY}.parquet
    entries = []
    for filename, min_time, max_time, bar_count in rows:
        parts = Path(filename).parts
        market, symbol, interval = parts[-4], parts[-3], parts[-2]
        entries.append({
            "market": market,
            "symbol": symbol,
            "interval": interval,
            "min_time": int(min_time),
            "max_time": int(max_time),
            "bar_count": int(bar_count),
        })
    entries.sort(key=lambda e: (e["market"], e["symbol"], e["interval"]))

    manifest = {"partitions": entries}
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = out_dir / DEFAULT_MANIFEST_NAME
    tmp = manifest_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, manifest_path)
    return manifest
