import asyncio
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import httpx
import typer
from rich.console import Console
from rich.table import Table

from .archive_index import (
    filter_tasks_by_index,
    needed_granularities,
    resolve_symbol,
)
from .config import DEFAULT_CONCURRENCY, DEFAULT_OUT_DIR, MarketType
from .fetcher import fetch_all
from .parser import parse_zip_to_dataframe
from .presets import expand_symbols
from .rest_gap_filler import fill_gap
from .storage import update_manifest, upsert_parquet
from .url_builder import build_download_tasks

app = typer.Typer(add_completion=False, help="Binance 历史 K 线下载与清洗工具")
console = Console()


def _parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


async def _sync_impl(
    market: MarketType,
    symbols: list[str],
    interval: str,
    start: date,
    end: date,
    out_dir: Path,
    concurrency: int,
    include_today: bool,
    live_log: bool = False,
    skip_missing: bool = True,
) -> None:
    today = datetime.now(timezone.utc).date()
    raw_root = out_dir / "raw"
    parquet_root = out_dir / "parquet"

    async def process(client: httpx.AsyncClient, symbol: str, start_d: date, end_d: date, index=None) -> None:
        console.print(f"[bold cyan]{market.value} {symbol} {interval}[/bold cyan] {start_d} → {end_d}")
        tasks = build_download_tasks(market, symbol, interval, start_d, end_d, today_utc=today)

        if index is not None:
            tasks = filter_tasks_by_index(tasks, index)
            if not tasks:
                console.print("  [yellow]跳过我：请求区间内没有归档数据[/yellow]")
                return

        results = await fetch_all(
            tasks, raw_root, concurrency=concurrency, client=client,
            show_progress=not live_log, log_lines=live_log,
        )

        status_counts: dict[str, int] = {}
        for r in results:
            status_counts[r.status] = status_counts.get(r.status, 0) + 1
            if r.status == "failed":
                console.print(f"[red]failed[/red] {r.task.relative_zip_path}: {r.error}")

        written = 0
        for r in results:
            if r.local_zip_path is None:
                continue
            df = parse_zip_to_dataframe(r.local_zip_path)
            written += upsert_parquet(parquet_root, market, symbol, interval, df)
            # Parquet 已落地，zip 仅作断点缓存，立即删除以省磁盘
            zip_path = r.local_zip_path
            for leftover in (zip_path, zip_path.with_name(zip_path.name + ".CHECKSUM")):
                try:
                    leftover.unlink(missing_ok=True)
                except OSError:
                    pass

        if include_today and end_d >= today:
            gap_df = await fill_gap(parquet_root, market, symbol, interval, client=client)
            if not gap_df.empty:
                written += upsert_parquet(parquet_root, market, symbol, interval, gap_df)
                console.print(f"  REST 补齐 {len(gap_df)} 根")

        console.print(f"  {status_counts or '无任务'} → 写入 {written} 个年份分区")

    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as client:
        if not skip_missing:
            for symbol in symbols:
                await process(client, symbol, start, end)
        else:
            # 先探测归档实际覆盖范围（会同时输出实际符号，如 PEPE -> 1000PEPEUSDT）
            probe = build_download_tasks(
                market, "PROBE", interval, start, end, today_utc=today
            )
            granularities = needed_granularities(probe) or ("monthly",)

            for base in symbols:
                resolved, index = await resolve_symbol(
                    client, market, base, interval, granularities
                )
                if resolved is None:
                    console.print(f"[yellow]跳过 {base}：归档中没有该标的[/yellow]")
                    continue
                if resolved != base:
                    console.print(f"[dim]映射 {base} → {resolved}[/dim]")
                await process(client, resolved, start, end, index=index)

    update_manifest(out_dir)
    console.print(f"[green]manifest 已更新：{out_dir / 'manifest.json'}[/green]")


@app.command()
def sync(
    market: MarketType = typer.Option(MarketType.SPOT, "--market", help="spot / futures_um / futures_cm"),
    symbols: str = typer.Option(
        ..., "--symbols",
        help="逗号/空格分隔的币种，或 @usdt_perp 预设清单；可写 PEPE 自动映射 1000PEPEUSDT",
    ),
    interval: str = typer.Option("1m", "--interval"),
    start: str = typer.Option(..., "--start", help="YYYY-MM-DD"),
    end: str = typer.Option(None, "--end", help="YYYY-MM-DD，默认今天"),
    out_dir: Path = typer.Option(Path(DEFAULT_OUT_DIR), "--out-dir"),
    concurrency: int = typer.Option(DEFAULT_CONCURRENCY, "--concurrency"),
    include_today: bool = typer.Option(True, "--include-today/--no-include-today"),
    live_log: bool = typer.Option(
        False, "--live-log",
        help="逐行打印每个文件的下载结果（适合 VPS / 重定向日志）",
    ),
    skip_missing: bool = typer.Option(
        True, "--skip-missing/--no-skip-missing",
        help="下载前先查归档，跳过无数据的标的并只拉有记录的月份",
    ),
) -> None:
    """下载并清洗历史 K 线。"""
    try:
        symbol_list = expand_symbols(symbols)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc

    start_date = _parse_date(start)
    end_date = _parse_date(end) if end else datetime.now(timezone.utc).date()
    asyncio.run(
        _sync_impl(
            market, symbol_list, interval, start_date, end_date,
            out_dir, concurrency, include_today,
            live_log=live_log, skip_missing=skip_missing,
        )
    )


@app.command()
def inspect(out_dir: Path = typer.Option(Path(DEFAULT_OUT_DIR), "--out-dir")) -> None:
    """查看本地已同步的标的时间范围与根数。"""
    parquet_root = out_dir / "parquet"
    glob_path = str(parquet_root / "**" / "*.parquet")

    con = duckdb.connect()
    try:
        raw_rows = con.execute(
            """
            SELECT filename, min(time), max(time), count(*)
            FROM read_parquet(?, filename=true)
            GROUP BY filename
            """,
            [glob_path],
        ).fetchall()
    except duckdb.IOException:
        raw_rows = []
    finally:
        con.close()

    rows = []
    for filename, min_time, max_time, bar_count in raw_rows:
        parts = Path(filename).parts
        rows.append((parts[-4], parts[-3], parts[-2], min_time, max_time, bar_count))
    rows.sort(key=lambda r: (r[0], r[1], r[2]))

    if not rows:
        console.print("[yellow]未找到任何 Parquet 数据[/yellow]")
        return

    table = Table(title="本地 K 线数据")
    for col in ("market", "symbol", "interval", "start_utc", "end_utc", "bars"):
        table.add_column(col)
    for market, symbol, interval, min_time, max_time, bar_count in rows:
        start_s = datetime.fromtimestamp(min_time, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        end_s = datetime.fromtimestamp(max_time, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        table.add_row(market, symbol, interval, start_s, end_s, str(bar_count))
    console.print(table)


if __name__ == "__main__":
    app()
