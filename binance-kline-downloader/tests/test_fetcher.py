import hashlib
import io
import zipfile
from datetime import date
from pathlib import Path

import httpx
import pytest

from downloader.config import MarketType
from downloader.fetcher import fetch_all, fetch_one, verify_sha256
from downloader.url_builder import build_download_tasks


def _make_zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("BTCUSDT-1d-2025-01-01.csv", "1704067200000,1,2,0.5,1.5,10,0,0,0,0,0,0\n")
    return buf.getvalue()


ZIP_BYTES = _make_zip_bytes()
ZIP_HASH = hashlib.sha256(ZIP_BYTES).hexdigest()


def _tasks():
    return build_download_tasks(
        MarketType.SPOT, "BTCUSDT", "1d",
        date(2025, 1, 1), date(2025, 1, 2), today_utc=date(2025, 1, 5),
    )


def _transport_factory(hash_value: str = ZIP_HASH, missing: bool = False):
    calls = {"zip": 0, "checksum": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if missing:
            return httpx.Response(404)
        if url.endswith(".CHECKSUM"):
            calls["checksum"] += 1
            name = url.rsplit("/", 1)[-1].removesuffix(".CHECKSUM")
            return httpx.Response(200, text=f"{hash_value}  {name}\n")
        calls["zip"] += 1
        return httpx.Response(200, content=ZIP_BYTES)

    return httpx.MockTransport(handler), calls


def test_verify_sha256(tmp_path: Path):
    f = tmp_path / "a.bin"
    f.write_bytes(ZIP_BYTES)
    assert verify_sha256(f, ZIP_HASH)
    assert verify_sha256(f, ZIP_HASH.upper())
    assert not verify_sha256(f, "0" * 64)


async def test_download_then_cache_hit(tmp_path: Path):
    transport, calls = _transport_factory()
    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
        results = await fetch_all(_tasks(), tmp_path, client=client, show_progress=False)

    assert all(r.status == "downloaded" for r in results)
    assert len(results) == 2
    for r in results:
        assert r.local_zip_path is not None and r.local_zip_path.exists()
        checksum = r.local_zip_path.with_name(r.local_zip_path.name + ".CHECKSUM")
        assert checksum.exists()
    assert calls["zip"] == 2

    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
        results2 = await fetch_all(_tasks(), tmp_path, client=client, show_progress=False)
    assert all(r.status == "cached" for r in results2)
    assert calls["zip"] == 2  # 未再次下载


async def test_404_checksum_is_not_found(tmp_path: Path):
    transport, _ = _transport_factory(missing=True)
    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
        result = await fetch_one(client, _tasks()[0], tmp_path)
    assert result.status == "not_found"
    assert result.local_zip_path is None


async def test_checksum_mismatch_fails(tmp_path: Path):
    transport, _ = _transport_factory(hash_value="f" * 64)
    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
        result = await fetch_one(client, _tasks()[0], tmp_path)
    assert result.status == "failed"
    assert "ChecksumMismatch" in result.error
    assert not (tmp_path / result.task.relative_zip_path).exists()
    assert not (tmp_path / (result.task.relative_zip_path + ".tmp")).exists()


async def test_corrupt_cache_is_redownloaded(tmp_path: Path):
    transport, calls = _transport_factory()
    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
        await fetch_one(client, _tasks()[0], tmp_path)
    # 破坏缓存 zip
    target = tmp_path / _tasks()[0].relative_zip_path
    target.write_bytes(b"corrupted")
    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
        result = await fetch_one(client, _tasks()[0], tmp_path)
    assert result.status == "downloaded"
    assert calls["zip"] == 2
    assert verify_sha256(target, ZIP_HASH)
