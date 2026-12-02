"""通过 S3 列表接口探测 data.binance.vision 实际存在哪些归档月份/日期。

用于：
  - 自动跳过 USD-M 没有数据的标的（归档不存在，而不是靠 404 试探）
  - 自动处理 1000 倍合约命名（PEPE -> 1000PEPEUSDT）
  - 自动把任务裁剪到标的上线~退市区间（如 LUNA 到 2022-05、MATIC 到 2024-09）
"""
import asyncio
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field

import httpx

from .config import MARKET_URL_PREFIX, MarketType
from .url_builder import DownloadTask

S3_LIST_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
KEY_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"


@dataclass
class ArchiveIndex:
    monthly: set[str] = field(default_factory=set)  # {"2021-01", ...}
    daily: set[str] = field(default_factory=set)    # {"2025-02-03", ...}

    @property
    def is_empty(self) -> bool:
        return not self.monthly and not self.daily


async def _list_keys(
    client: httpx.AsyncClient,
    prefix: str,
    max_pages: int = 20,
) -> list[str]:
    """分页列出 S3 前缀下所有对象 key。"""
    keys: list[str] = []
    marker = ""
    for _ in range(max_pages):
        params = {"prefix": prefix, "max-keys": 1000}
        if marker:
            params["marker"] = marker
        resp = await client.get(S3_LIST_URL, params=params)
        resp.raise_for_status()
        root = _parse_xml(resp.text)
        page = [
            el.text for el in root.iter(f"{KEY_NS}Key") if el.text
        ]
        if not page:
            break
        keys.extend(page)
        truncated = (root.findtext(f"{KEY_NS}IsTruncated") or "").lower() == "true"
        if not truncated:
            break
        marker = page[-1]
    return keys


def _parse_xml(text: str):
    return ET.fromstring(text)


def _label_pattern(symbol: str, interval: str) -> re.Pattern[str]:
    return re.compile(
        rf"^{re.escape(symbol)}-{re.escape(interval)}-(\d{{4}}-\d{{2}}(?:-\d{{2}})?)\.zip$"
    )


def parse_labels(keys: list[str], symbol: str, interval: str) -> ArchiveIndex:
    pattern = _label_pattern(symbol, interval)
    index = ArchiveIndex()
    for key in keys:
        name = key.rsplit("/", 1)[-1]
        m = pattern.match(name)
        if not m:
            continue
        label = m.group(1)
        if len(label) == 7:
            index.monthly.add(label)
        else:
            index.daily.add(label)
    return index


async def load_archive_index(
    client: httpx.AsyncClient,
    market: MarketType,
    symbol: str,
    interval: str,
    granularities: tuple[str, ...] = ("monthly", "daily"),
) -> ArchiveIndex:
    prefix_root = f"data/{MARKET_URL_PREFIX[market]}"
    index = ArchiveIndex()
    for granularity in granularities:
        prefix = f"{prefix_root}/{granularity}/klines/{symbol}/{interval}/"
        keys = await _list_keys(client, prefix)
        part = parse_labels(keys, symbol, interval)
        if granularity == "monthly":
            index.monthly |= part.monthly
        else:
            index.daily |= part.daily
    return index


def _candidates(base: str) -> list[str]:
    base = base.upper()
    if base.endswith("USDT"):
        return [base]
    # 币安对小币种使用 1000 倍合约名（1000PEPEUSDT 等）
    return [f"{base}USDT", f"1000{base}USDT"]


async def resolve_symbol(
    client: httpx.AsyncClient,
    market: MarketType,
    base: str,
    interval: str,
    granularities: tuple[str, ...] = ("monthly", "daily"),
) -> tuple[str | None, ArchiveIndex | None]:
    """把用户输入的币种（如 PEPE）解析成归档中真实存在的符号。"""
    for candidate in _candidates(base):
        index = await load_archive_index(
            client, market, candidate, interval, granularities
        )
        if not index.is_empty:
            return candidate, index
    return None, None


def filter_tasks_by_index(
    tasks: list[DownloadTask], index: ArchiveIndex
) -> list[DownloadTask]:
    kept = []
    for task in tasks:
        pool = index.monthly if task.granularity == "monthly" else index.daily
        if task.period_label in pool:
            kept.append(task)
    return kept


def needed_granularities(tasks: list[DownloadTask]) -> tuple[str, ...]:
    granularities = {t.granularity for t in tasks}
    return tuple(g for g in ("monthly", "daily") if g in granularities)
