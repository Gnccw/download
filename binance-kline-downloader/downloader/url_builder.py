import calendar
from dataclasses import dataclass
from datetime import date, timedelta

from .config import BASE_VISION_URL, MARKET_URL_PREFIX, MarketType


@dataclass(frozen=True)
class DownloadTask:
    market: MarketType
    symbol: str
    interval: str
    granularity: str        # "monthly" | "daily"
    period_label: str       # "2025-01" 或 "2025-02-03"
    zip_url: str
    checksum_url: str
    relative_zip_path: str  # 例如 "spot/BTCUSDT/1m/BTCUSDT-1m-2025-01.zip"


def _month_end(year: int, month: int) -> date:
    return date(year, month, calendar.monthrange(year, month)[1])


def _iter_months(start: date, end: date):
    """Yield (year, month) for every natural month touched by [start, end]."""
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        yield year, month
        if month == 12:
            year, month = year + 1, 1
        else:
            month += 1


def _make_task(market, symbol, interval, granularity, period_label, prefix) -> DownloadTask:
    name = f"{symbol}-{interval}-{period_label}.zip"
    rel = f"{market.value}/{symbol}/{interval}/{name}"
    zip_url = f"{BASE_VISION_URL}/{prefix}/{granularity}/klines/{symbol}/{interval}/{name}"
    return DownloadTask(
        market=market,
        symbol=symbol,
        interval=interval,
        granularity=granularity,
        period_label=period_label,
        zip_url=zip_url,
        checksum_url=zip_url + ".CHECKSUM",
        relative_zip_path=rel,
    )


def build_download_tasks(
    market: MarketType,
    symbol: str,
    interval: str,
    start_date: date,
    end_date: date,
    today_utc: date | None = None,
) -> list[DownloadTask]:
    if today_utc is None:
        today_utc = date.today()

    cutoff_date = min(end_date, today_utc - timedelta(days=1))
    if start_date > cutoff_date:
        return []

    prefix = MARKET_URL_PREFIX[market]
    tasks: list[DownloadTask] = []

    for year, month in _iter_months(start_date, cutoff_date):
        month_first = date(year, month, 1)
        month_last = _month_end(year, month)
        fully_covered = month_first >= start_date and month_last <= cutoff_date
        finished = month_last < today_utc

        if fully_covered and finished:
            label = f"{year:04d}-{month:02d}"
            tasks.append(_make_task(market, symbol, interval, "monthly", label, prefix))
            continue

        day = max(month_first, start_date)
        last_day = min(month_last, cutoff_date)
        while day <= last_day:
            label = day.strftime("%Y-%m-%d")
            tasks.append(_make_task(market, symbol, interval, "daily", label, prefix))
            day += timedelta(days=1)

    return tasks
