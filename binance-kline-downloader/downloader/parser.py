import io
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

BINANCE_KLINE_COLUMNS = [
    "open_time", "open", "high", "low", "close", "volume",
    "close_time", "quote_volume", "count",
    "taker_buy_volume", "taker_buy_quote_volume", "ignore",
]

OUTPUT_COLUMNS = ["time", "open", "high", "low", "close", "volume"]
OUTPUT_DTYPES = {
    "time": "int64",
    "open": "float64",
    "high": "float64",
    "low": "float64",
    "close": "float64",
    "volume": "float64",
}


def normalize_to_seconds(series: pd.Series) -> pd.Series:
    ts = series.to_numpy(dtype=np.int64)
    out = np.where(ts >= 10**14, ts // 1_000_000, np.where(ts >= 10**11, ts // 1_000, ts))
    return pd.Series(out, index=series.index, dtype="int64")


def _read_csv_bytes(raw: bytes) -> pd.DataFrame:
    first_line = raw.split(b"\n", 1)[0].decode("utf-8", errors="replace")
    first_cell = first_line.split(",", 1)[0].strip()
    has_header = not first_cell.isdigit()

    if has_header:
        df = pd.read_csv(io.BytesIO(raw), header=0, dtype=str)
        df = df.iloc[:, : len(BINANCE_KLINE_COLUMNS)]
        df.columns = BINANCE_KLINE_COLUMNS
    else:
        df = pd.read_csv(io.BytesIO(raw), header=None, names=BINANCE_KLINE_COLUMNS, dtype=str)
    return df


def parse_zip_to_dataframe(zip_path: Path) -> pd.DataFrame:
    with zipfile.ZipFile(zip_path) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise ValueError(f"No CSV found in {zip_path}")
        raw = zf.read(csv_names[0])

    df = _read_csv_bytes(raw)
    if df.empty:
        return pd.DataFrame({c: pd.Series(dtype=t) for c, t in OUTPUT_DTYPES.items()})

    out = pd.DataFrame({
        "time": normalize_to_seconds(df["open_time"]),
        "open": df["open"].astype("float64"),
        "high": df["high"].astype("float64"),
        "low": df["low"].astype("float64"),
        "close": df["close"].astype("float64"),
        "volume": df["volume"].astype("float64"),
    })
    return out.astype(OUTPUT_DTYPES)[OUTPUT_COLUMNS]
