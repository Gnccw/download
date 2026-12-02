"""归档索引 / 币种解析 / 预置清单的单元测试（不访问网络）。"""
import httpx
import pytest

from downloader.archive_index import (
    ArchiveIndex,
    filter_tasks_by_index,
    parse_labels,
    resolve_symbol,
)
from downloader.config import MarketType
from downloader.url_builder import build_download_tasks
from datetime import date


KEYS = [
    "data/futures/um/monthly/klines/1000PEPEUSDT/1m/1000PEPEUSDT-1m-2023-05.zip",
    "data/futures/um/monthly/klines/1000PEPEUSDT/1m/1000PEPEUSDT-1m-2023-05.zip.CHECKSUM",
    "data/futures/um/monthly/klines/1000PEPEUSDT/1m/1000PEPEUSDT-1m-2024-01.zip",
]


def test_parse_labels_monthly_and_daily():
    keys = KEYS + [
        "data/spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2025-02-03.zip",
    ]
    idx = parse_labels(keys, "1000PEPEUSDT", "1m")
    assert idx.monthly == {"2023-05", "2024-01"}
    assert idx.daily == set()

    daily = parse_labels(keys, "BTCUSDT", "1m")
    assert daily.daily == {"2025-02-03"}


def test_parse_labels_ignores_checksum_and_other_intervals():
    idx = parse_labels(
        KEYS + ["data/x/monthly/klines/1000PEPEUSDT/5m/1000PEPEUSDT-5m-2023-05.zip"],
        "1000PEPEUSDT", "1m",
    )
    assert idx.monthly == {"2023-05", "2024-01"}


def test_filter_tasks_by_index():
    tasks = build_download_tasks(
        MarketType.FUTURES_UM, "1000PEPEUSDT", "1m",
        date(2021, 1, 1), date(2024, 3, 31), today_utc=date(2025, 1, 1),
    )
    idx = ArchiveIndex(monthly={"2023-05", "2024-01"})
    kept = filter_tasks_by_index(tasks, idx)
    assert [t.period_label for t in kept] == ["2023-05", "2024-01"]


def _transport(prefix_keys: dict[str, list[str]]):
    def handler(request: httpx.Request) -> httpx.Response:
        prefix = request.url.params.get("prefix", "")
        keys = prefix_keys.get(prefix, [])
        body = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            "<IsTruncated>false</IsTruncated>"
            + "".join(f"<Contents><Key>{k}</Key><Size>1</Size></Contents>" for k in keys)
            + "</ListBucketResult>"
        )
        return httpx.Response(200, text=body)

    return httpx.MockTransport(handler)


async def test_resolve_symbol_falls_back_to_1000_contract():
    base = "data/futures/um/monthly/klines"
    transport = _transport({
        f"{base}/PEPEUSDT/1m/": [],
        f"{base}/1000PEPEUSDT/1m/": [
            "data/futures/um/monthly/klines/1000PEPEUSDT/1m/1000PEPEUSDT-1m-2023-05.zip"
        ],
    })
    async with httpx.AsyncClient(transport=transport) as client:
        symbol, index = await resolve_symbol(
            client, MarketType.FUTURES_UM, "PEPE", "1m", ("monthly",)
        )
    assert symbol == "1000PEPEUSDT"
    assert index.monthly == {"2023-05"}


async def test_resolve_symbol_returns_none_when_absent():
    transport = _transport({})
    async with httpx.AsyncClient(transport=transport) as client:
        symbol, index = await resolve_symbol(
            client, MarketType.FUTURES_UM, "AIDOGE", "1m", ("monthly",)
        )
    assert symbol is None and index is None
