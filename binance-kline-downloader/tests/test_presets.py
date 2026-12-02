"""预置清单相关测试。"""
import pytest

from downloader.presets import (
    ALL_INTERVALS,
    BATCHES,
    BATCHES_3,
    BATCHES_4,
    USDT_PERP_BASE,
    expand_symbols,
)

NO_DATA = {"CORE", "CEL", "GFT", "STARL", "CSPR", "AIDOGE", "FITFI", "GODS", "MSN", "CRO"}
EXPECTED_INTERVALS = {
    "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h",
    "6h", "8h", "12h", "1d", "3d", "1w", "1mo",
}


@pytest.mark.parametrize("batches,expected_n", [(BATCHES_4, 4), (BATCHES_3, 3)])
def test_batches_cover_all_available_symbols_without_overlap(batches, expected_n):
    batched = [s for lst in batches.values() for s in lst]
    assert len(batches) == expected_n
    assert len(batched) == len(set(batched))
    assert set(batched) == set(USDT_PERP_BASE) - NO_DATA


@pytest.mark.parametrize("batches", [BATCHES_4, BATCHES_3])
def test_each_batch_is_balanced_and_non_empty(batches):
    sizes = [len(lst) for lst in batches.values()]
    assert all(s > 0 for s in sizes)
    assert max(sizes) - min(sizes) <= 2


def test_all_intervals_complete():
    assert set(ALL_INTERVALS) == EXPECTED_INTERVALS
    assert len(ALL_INTERVALS) == len(EXPECTED_INTERVALS)


def test_default_batches_are_three():
    assert BATCHES is BATCHES_3


def test_expand_batch_preset():
    # @batchN 固定指 4 批方案，@batchNx3 固定指 3 批方案，不随默认方案漂移
    assert expand_symbols("@batch1") == BATCHES_4[1]
    assert expand_symbols("@BATCH4") == BATCHES_4[4]


def test_expand_three_batch_preset():
    assert expand_symbols("@batch1x3") == BATCHES_3[1]
    assert expand_symbols("@batch3x3") == BATCHES_3[3]


def test_expand_symbols_preset_and_dedup():
    syms = expand_symbols("@usdt_perp")
    assert syms == USDT_PERP_BASE
    assert len(syms) == len(set(syms))


def test_expand_symbols_comma_and_space():
    assert expand_symbols("btc, eth, act sol") == ["BTC", "ETH", "ACT", "SOL"]
    assert expand_symbols("BTCUSDT") == ["BTCUSDT"]


def test_expand_symbols_unknown_preset():
    with pytest.raises(ValueError):
        expand_symbols("@nope")
