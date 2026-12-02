from datetime import date

from downloader.config import BASE_VISION_URL, MarketType
from downloader.url_builder import build_download_tasks


def _labels(tasks):
    return [(t.granularity, t.period_label) for t in tasks]


def test_cross_year_split():
    tasks = build_download_tasks(
        MarketType.SPOT,
        "BTCUSDT",
        "1m",
        date(2024, 12, 28),
        date(2025, 2, 3),
        today_utc=date(2025, 2, 5),
    )

    monthly = [t for t in tasks if t.granularity == "monthly"]
    daily = [t for t in tasks if t.granularity == "daily"]

    assert [t.period_label for t in monthly] == ["2025-01"]
    assert monthly[0].zip_url == (
        f"{BASE_VISION_URL}/spot/monthly/klines/BTCUSDT/1m/BTCUSDT-1m-2025-01.zip"
    )
    assert monthly[0].checksum_url == monthly[0].zip_url + ".CHECKSUM"
    assert monthly[0].relative_zip_path == "spot/BTCUSDT/1m/BTCUSDT-1m-2025-01.zip"

    expected_daily = (
        ["2024-12-28", "2024-12-29", "2024-12-30", "2024-12-31"]
        + ["2025-02-01", "2025-02-02", "2025-02-03"]
    )
    assert [t.period_label for t in daily] == expected_daily
    assert daily[0].zip_url == (
        f"{BASE_VISION_URL}/spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2024-12-28.zip"
    )

    # 任务按日期顺序生成：12 月日度在前，1 月月度随后，2 月日度最后
    assert _labels(tasks)[:4] == [
        ("daily", "2024-12-28"), ("daily", "2024-12-29"),
        ("daily", "2024-12-30"), ("daily", "2024-12-31"),
    ]
    assert tasks[4].granularity == "monthly"
    assert len(tasks) == 8


def test_cutoff_excludes_today_and_later():
    tasks = build_download_tasks(
        MarketType.SPOT,
        "ETHUSDT",
        "1d",
        date(2025, 3, 1),
        date(2025, 3, 10),
        today_utc=date(2025, 3, 5),
    )
    assert _labels(tasks) == [
        ("daily", "2025-03-01"),
        ("daily", "2025-03-02"),
        ("daily", "2025-03-03"),
        ("daily", "2025-03-04"),
    ]


def test_futures_um_url_prefix():
    tasks = build_download_tasks(
        MarketType.FUTURES_UM,
        "BTCUSDT",
        "1h",
        date(2025, 1, 1),
        date(2025, 1, 31),
        today_utc=date(2025, 2, 1),
    )
    assert len(tasks) == 1
    assert tasks[0].granularity == "monthly"
    assert tasks[0].zip_url == (
        f"{BASE_VISION_URL}/futures/um/monthly/klines/BTCUSDT/1h/BTCUSDT-1h-2025-01.zip"
    )
    assert tasks[0].relative_zip_path == "futures_um/BTCUSDT/1h/BTCUSDT-1h-2025-01.zip"


def test_futures_cm_url_prefix():
    tasks = build_download_tasks(
        MarketType.FUTURES_CM,
        "BTCUSD_PERP",
        "1d",
        date(2025, 1, 1),
        date(2025, 1, 31),
        today_utc=date(2025, 2, 1),
    )
    assert tasks[0].zip_url == (
        f"{BASE_VISION_URL}/futures/cm/monthly/klines/BTCUSD_PERP/1d/BTCUSD_PERP-1d-2025-01.zip"
    )


def test_current_month_uses_daily():
    tasks = build_download_tasks(
        MarketType.SPOT,
        "BTCUSDT",
        "1m",
        date(2025, 2, 1),
        date(2025, 2, 28),
        today_utc=date(2025, 2, 20),
    )
    assert all(t.granularity == "daily" for t in tasks)
    assert tasks[-1].period_label == "2025-02-19"


def test_empty_range_when_start_after_cutoff():
    assert build_download_tasks(
        MarketType.SPOT, "BTCUSDT", "1m",
        date(2025, 3, 5), date(2025, 3, 10), today_utc=date(2025, 3, 5),
    ) == []
