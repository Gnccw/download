import asyncio
import hashlib
import os
from dataclasses import dataclass
from pathlib import Path

import httpx
from rich.progress import Progress, BarColumn, TextColumn, TimeElapsedColumn
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from .config import DEFAULT_CONCURRENCY
from .url_builder import DownloadTask

CHUNK_SIZE = 65536


@dataclass
class FetchResult:
    task: DownloadTask
    local_zip_path: Path | None
    status: str  # "downloaded" | "cached" | "not_found" | "failed"
    error: str | None = None


class ChecksumMismatch(Exception):
    pass


class HttpError(Exception):
    pass


def verify_sha256(file_path: Path, expected_hash: str) -> bool:
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(CHUNK_SIZE)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest().lower() == expected_hash.strip().lower()


def _read_expected_hash(checksum_path: Path) -> str:
    content = checksum_path.read_text(encoding="utf-8")
    return content.split()[0].lower()


def _cached_ok(zip_path: Path, checksum_path: Path) -> bool:
    if not (zip_path.exists() and checksum_path.exists()):
        return False
    try:
        return verify_sha256(zip_path, _read_expected_hash(checksum_path))
    except (OSError, IndexError):
        return False


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=4),
    retry=retry_if_exception_type((ChecksumMismatch, httpx.HTTPError, HttpError)),
    reraise=True,
)
async def _download_and_verify(
    client: httpx.AsyncClient,
    task: DownloadTask,
    zip_path: Path,
    checksum_path: Path,
) -> None:
    resp = await client.get(task.checksum_url)
    if resp.status_code == 404:
        raise FileNotFoundError(task.checksum_url)
    resp.raise_for_status()
    expected_hash = resp.text.split()[0].lower()

    zip_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = zip_path.with_name(zip_path.name + ".tmp")

    async with client.stream("GET", task.zip_url) as zip_resp:
        if zip_resp.status_code == 404:
            raise FileNotFoundError(task.zip_url)
        zip_resp.raise_for_status()
        with open(tmp_path, "wb") as f:
            async for chunk in zip_resp.aiter_bytes(CHUNK_SIZE):
                f.write(chunk)

    if not verify_sha256(tmp_path, expected_hash):
        tmp_path.unlink(missing_ok=True)
        raise ChecksumMismatch(f"SHA-256 mismatch for {task.zip_url}")

    os.replace(tmp_path, zip_path)
    checksum_path.write_text(resp.text, encoding="utf-8")


async def fetch_one(
    client: httpx.AsyncClient,
    task: DownloadTask,
    raw_root: Path,
) -> FetchResult:
    zip_path = raw_root / task.relative_zip_path
    checksum_path = zip_path.with_name(zip_path.name + ".CHECKSUM")

    if _cached_ok(zip_path, checksum_path):
        return FetchResult(task, zip_path, "cached")

    try:
        await _download_and_verify(client, task, zip_path, checksum_path)
    except FileNotFoundError:
        return FetchResult(task, None, "not_found")
    except Exception as exc:  # noqa: BLE001 - 记录所有失败，不中断整体任务
        return FetchResult(task, None, "failed", error=f"{type(exc).__name__}: {exc}")

    return FetchResult(task, zip_path, "downloaded")


async def fetch_all(
    tasks: list[DownloadTask],
    raw_root: Path,
    concurrency: int = DEFAULT_CONCURRENCY,
    client: httpx.AsyncClient | None = None,
    show_progress: bool = True,
    log_lines: bool = False,
) -> list[FetchResult]:
    """并发下载全部任务。

    show_progress: rich 进度条（交互式终端）。
    log_lines: 每完成一个任务打印一行，适合重定向到日志文件（如 VPS 后台运行）。
    """
    semaphore = asyncio.Semaphore(concurrency)
    own_client = client is None
    if own_client:
        client = httpx.AsyncClient(timeout=30.0, follow_redirects=True)

    progress = Progress(
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("{task.completed}/{task.total}"),
        TimeElapsedColumn(),
        disable=not show_progress,
    )
    results: list[FetchResult] = []
    total = len(tasks)

    async def worker(index: int, task: DownloadTask) -> FetchResult:
        async with semaphore:
            result = await fetch_one(client, task, raw_root)
        progress.advance(progress_task)
        if log_lines:
            tag = result.status
            detail = f" {result.error}" if result.error else ""
            print(
                f"[{index}/{total}] {tag:<10} {task.relative_zip_path}{detail}",
                flush=True,
            )
        return result

    try:
        with progress:
            progress_task = progress.add_task("Downloading", total=total)
            results = await asyncio.gather(
                *(worker(i + 1, t) for i, t in enumerate(tasks))
            )
    finally:
        if own_client:
            await client.aclose()

    return list(results)
