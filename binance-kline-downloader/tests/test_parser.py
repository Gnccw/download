import io
import zipfile
from pathlib import Path

import pandas as pd
import pytest

from downloader.parser import normalize_to_seconds, parse_zip_to_dataframe


def _zip_with_csv(tmp_path: Path, name: str, content: str) -> Path:
    path = tmp_path / f"{name}.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(f"{name}.csv", content)
    return path


def test_normalize_mixed_ms_and_us():
    s = pd.Series([1704067200000, 1704067200000000, 1704067200])
    out = normalize_to_seconds(s)
    assert list(out) == [1704067200, 1704067200, 1704067200]
    assert out.dtype == "int64"


def test_spot_no_header_mixed_precision(tmp_path: Path):
    content = (
        "1704067200000,1.0,2.0,0.5,1.5,10,1704070799999,15,3,5,7,0\n"
        "1704067260000000,1.5,2.5,1.0,2.0,20,1704070859999999,30,4,6,8,0\n"
    )
    df = parse_zip_to_dataframe(_zip_with_csv(tmp_path, "BTCUSDT-1m-2025-01-01", content))

    assert list(df.columns) == ["time", "open", "high", "low", "close", "volume"]
    assert str(df["time"].dtype) == "int64"
    assert list(df["time"]) == [1704067200, 1704067260]
    assert list(df["volume"]) == [10.0, 20.0]
    for col in ("open", "high", "low", "close", "volume"):
        assert str(df[col].dtype) == "float64"


def test_futures_with_header(tmp_path: Path):
    content = (
        "open_time,open,high,low,close,volume,close_time,quote_volume,count,"
        "taker_buy_volume,taker_buy_quote_volume,ignore\n"
        "1704067200000,1.0,2.0,0.5,1.5,10,1704070799999,15,3,5,7,0\n"
    )
    df = parse_zip_to_dataframe(_zip_with_csv(tmp_path, "BTCUSDT-1d-2025-01-01", content))
    assert len(df) == 1
    assert int(df["time"].iloc[0]) == 1704067200
    assert float(df["close"].iloc[0]) == 1.5


def test_header_detection_uses_first_cell(tmp_path: Path):
    # 首行首字段是数字 -> 无表头
    content = "1704067200000,1,2,0.5,1.5,10,0,0,0,0,0,0\n"
    df = parse_zip_to_dataframe(_zip_with_csv(tmp_path, "x", content))
    assert len(df) == 1


def test_zip_without_csv_raises(tmp_path: Path):
    path = tmp_path / "bad.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("readme.txt", "no csv here")
    with pytest.raises(ValueError):
        parse_zip_to_dataframe(path)
