# 币安历史 K 线极速下载与本地存储工具开发计划（详细执行版）

> **给 AI 编程助手的指令**：  
> 请严格按照本文件从 **Phase 0** 到 **Phase 3** 顺序实现。本计划已为你写好所有关键函数签名、数据结构、URL 模板和边界处理逻辑，**请勿擅自修改字段名或目录结构**。每完成一个 Phase，必须运行对应的验收命令并确保全部通过后再进入下一阶段。

## 1. 项目定位与技术栈

本项目是一个**独立、无前端依赖的 Python 高性能历史 K 线下载与清洗工具**，从 [Binance Data Collection](https://data.binance.vision/)（[binance/binance-public-data](https://github.com/binance/binance-public-data)）并发拉取现货（Spot）、U 本位合约（USD-M Futures）和币本位合约（COIN-M Futures）历史 K 线，清洗归一化后保存为列式 **Parquet** 文件，供看盘系统或量化回测引擎直接读取。

### 1.1 精确依赖清单（`requirements.txt`）

```text
httpx>=0.27.0
tenacity>=8.2.0
pandas>=2.2.0
pyarrow>=15.0.0
duckdb>=1.0.0
typer>=0.12.0
rich>=13.7.0
pytest>=8.0.0
pytest-asyncio>=0.23.0
```

### 1.2 目录结构与数据保存位置

```text
binance-kline-downloader/
├── .gitignore                         # 必须包含 data/、__pycache__/、.pytest_cache/
├── data/                              # 默认输出根目录（可通过 --out-dir 覆盖）
│   ├── raw/                           # 原始 .zip 与 .CHECKSUM 缓存（用于断点跳过）
│   │   └── {market}/{symbol}/{interval}/
│   ├── parquet/                       # 清洗后的标准 Parquet 分区（看盘系统直读目录）
│   │   └── {market}/{symbol}/{interval}/{YYYY}.parquet
│   └── manifest.json                  # 已同步标的、周期与时间范围清单
├── downloader/
│   ├── __init__.py
│   ├── config.py                      # 常量、URL 前缀、并发数与默认路径
│   ├── url_builder.py                 # 月度/日度归档 URL 拆分逻辑
│   ├── fetcher.py                     # httpx 异步并发下载 + SHA-256 校验
│   ├── parser.py                      # ZIP 内存解压、表头兼容、毫秒/微秒归一化
│   ├── storage.py                     # 按年份合并、去重升序写入 Parquet + manifest
│   ├── rest_gap_filler.py             # 用币安公开 REST /klines 补齐当日未归档数据
│   └── cli.py                         # Typer CLI 入口（sync / inspect）
├── tests/
│   ├── test_url_builder.py
│   ├── test_parser.py
│   └── test_storage.py
└── requirements.txt
```

## 2. 标准输出 Parquet Schema（严格固定）

无论下游是看盘终端还是回测系统，均只需读取 `data/parquet/{market}/{symbol}/{interval}/*.parquet`，列名与类型必须严格如下：

| 列名 | Pandas / Arrow 类型 | 说明 |
| :--- | :--- | :--- |
| `time` | `int64` | **UTC 秒级时间戳**（严格递增、无重复、无空值） |
| `open` | `float64` | 开盘价 |
| `high` | `float64` | 最高价 |
| `low` | `float64` | 最低价 |
| `close` | `float64` | 收盘价 |
| `volume` | `float64` | 成交量（Base Asset Volume） |

## 3. 分阶段详细实现与验收

### Phase 0：项目初始化与 URL 规划器

* **目标**：创建工程目录、`requirements.txt`、`config.py` 与 `url_builder.py`。
* **精确实现规范**：
  1. 在 `downloader/config.py` 中定义市场枚举与路径映射：
     ```python
     from enum import Enum

     class MarketType(str, Enum):
         SPOT = "spot"
         FUTURES_UM = "futures_um"
         FUTURES_CM = "futures_cm"

     MARKET_URL_PREFIX = {
         MarketType.SPOT: "spot",
         MarketType.FUTURES_UM: "futures/um",
         MarketType.FUTURES_CM: "futures/cm",
     }

     BASE_VISION_URL = "https://data.binance.vision/data"
     VALID_INTERVALS = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w", "1mo"}
     ```
  2. 在 `downloader/url_builder.py` 中定义任务数据类与规划函数：
     ```python
     from dataclasses import dataclass
     from datetime import date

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

     def build_download_tasks(
         market: MarketType,
         symbol: str,
         interval: str,
         start_date: date,
         end_date: date,
         today_utc: date | None = None,
     ) -> list[DownloadTask]:
         ...
     ```
  3. **日期拆分规则（务必严格执行）**：
     * 设 `cutoff_date = min(end_date, today_utc - timedelta(days=1))`（因为 `data.binance.vision` 为 T+1 归档，当日数据不走归档）。
     * 遍历从 `start_date` 到 `cutoff_date` 的每个自然月 `(year, month)`：
       * 如果该自然月**完整包含**在 `[start_date, cutoff_date]` 内，**且**该月最后一天 `< today_utc`（已完结月份）→ 生成 **1 个 `monthly` 任务**：
         `{BASE_VISION_URL}/{prefix}/monthly/klines/{SYMBOL}/{INTERVAL}/{SYMBOL}-{INTERVAL}-{YYYY}-{MM:02d}.zip`
       * 否则（首月/末月不完整，或属于当月）→ 对该月落入 `[start_date, cutoff_date]` 的每一天生成 **`daily` 任务**：
         `{BASE_VISION_URL}/{prefix}/daily/klines/{SYMBOL}/{INTERVAL}/{SYMBOL}-{INTERVAL}-{YYYY}-{MM:02d}-{DD:02d}.zip`
     * 每个任务的 `checksum_url = zip_url + ".CHECKSUM"`。
* **验收命令**：
  * 编写 `tests/test_url_builder.py` 测试跨年（`2024-12-28` 到 `2025-02-03`，假设 `today_utc=2025-02-05`），断言 `2025-01` 走 `monthly`、`2024-12-28~31` 和 `2025-02-01~03` 走 `daily`。
  * 运行：`pytest tests/test_url_builder.py -v`（全部 PASSED）。

### Phase 1：高并发异步下载器与 SHA-256 校验缓存

* **目标**：实现 `downloader/fetcher.py`，支持并发下载、断点跳过、404 容错与重试。
* **精确实现规范**：
  1. 定义返回结果模型：
     ```python
     @dataclass
     class FetchResult:
         task: DownloadTask
         local_zip_path: Path | None
         status: str  # "downloaded" | "cached" | "not_found" | "failed"
         error: str | None = None
     ```
  2. **SHA-256 校验逻辑**：
     * `.CHECKSUM` 文件内容格式为 `<64位十六进制哈希>  <文件名>`，取 `.split()[0].lower()` 即为期望 SHA-256。
     * 实现 `verify_sha256(file_path: Path, expected_hash: str) -> bool`，分块（`65536` 字节）读取计算 `hashlib.sha256`。
  3. **下载与缓存命中流程**：
     * 检查 `raw_dir / task.relative_zip_path` 与 `.CHECKSUM` 是否均已存在；若存在且 `verify_sha256` 通过，直接返回 `status="cached"`。
     * 使用 `httpx.AsyncClient(timeout=30.0, follow_redirects=True)` 与 `asyncio.Semaphore(concurrency)`（默认 `8`）。
     * 先请求 `checksum_url`：若返回 `404`，直接返回 `status="not_found"`（表示该币种当月未上线）。
     * 再流式下载 `zip_url` 到 `.zip.tmp`，下载完校验 SHA-256；校验通过后 `os.replace` 为正式 `.zip`，失败则删除 `.tmp` 并触发 `tenacity` 重试（最多 3 次，指数退避 `1s, 2s, 4s`）。
  4. 使用 `rich.progress.Progress` 展示总体进度条。
* **验收命令**：
  * 编写 `tests/test_fetcher.py`（使用 `httpx.MockTransport` 模拟 200 下载、SHA-256 校验、二次命中缓存及 404 跳过）。
  * 运行：`pytest tests/test_fetcher.py -v`（全部 PASSED）。

### Phase 2：CSV 解析、坑点兼容与 Parquet 分区存储

* **目标**：实现 `downloader/parser.py` 与 `downloader/storage.py`。
* **精确实现规范**：
  1. **币安 K 线 CSV 12 列固定顺序**：
     ```python
     BINANCE_KLINE_COLUMNS = [
         "open_time", "open", "high", "low", "close", "volume",
         "close_time", "quote_volume", "count",
         "taker_buy_volume", "taker_buy_quote_volume", "ignore",
     ]
     ```
  2. **在 `parser.py` 中实现 `parse_zip_to_dataframe(zip_path: Path) -> pd.DataFrame`**：
     * 使用 `zipfile.ZipFile(zip_path)` 读取第一个 `.csv` 文件的字节流（不解压到磁盘）。
     * 读取首行文本判断是否包含表头：如果首行第一个逗号前的字段 `first_cell.strip().isdigit()` 为 `False`（例如 Futures CSV 的 `"open_time"`），则 `header=0`；否则（Spot CSV 无表头）使用 `header=None, names=BINANCE_KLINE_COLUMNS`。
     * **时间戳归一化函数（兼容 2025 年微秒跳变）**：
       ```python
       def normalize_to_seconds(series: pd.Series) -> pd.Series:
           ts = series.astype("int64")
           # >= 1e14 为微秒(16位，2025年起Spot数据); >= 1e11 为毫秒(13位); 其余为秒(10位)
           return ts.where(ts < 10**11, ts // 1_000).where(ts < 10**14, ts // 1_000_000)
       ```
       注意上面链式写法要小心顺序，**推荐直接用 `numpy.select` 避免二义性**：
       ```python
       import numpy as np
       def normalize_to_seconds(series: pd.Series) -> pd.Series:
           ts = series.to_numpy(dtype=np.int64)
           out = np.where(ts >= 10**14, ts // 1_000_000, np.where(ts >= 10**11, ts // 1_000, ts))
           return pd.Series(out, index=series.index, dtype="int64")
       ```
     * 只保留 6 列并强制类型：`time (int64)`, `open (float64)`, `high (float64)`, `low (float64)`, `close (float64)`, `volume (float64)`。
  3. **在 `storage.py` 中实现 `upsert_parquet(parquet_root: Path, market: MarketType, symbol: str, interval: str, df: pd.DataFrame) -> int`**：
     * 根据 `pd.to_datetime(df["time"], unit="s", utc=True).dt.year` 按年份分组。
     * 对每个年份 `year` 的目标文件 `target = parquet_root / market.value / symbol / interval / f"{year}.parquet"`：
       * 若 `target.exists()`，先 `pd.read_parquet(target)`，与新数据 `pd.concat`。
       * 执行 `combined.drop_duplicates(subset=["time"], keep="last").sort_values("time").reset_index(drop=True)`。
       * **强制断言**：`assert combined["time"].is_monotonic_increasing and combined["time"].is_unique` 且 `assert (combined["time"] < 10**11).all()`。
       * 先写入 `target.with_suffix(".parquet.tmp")`（`compression="snappy"`），再 `os.replace(tmp, target)`。
     * 更新 `data/manifest.json`：用 DuckDB 扫描所有分区统计 `{market, symbol, interval, min_time, max_time, bar_count}`。
* **验收命令**：
  * 编写 `tests/test_parser.py` 和 `tests/test_storage.py`，构造包含无表头 Spot（混合 13 位毫秒与 16 位微秒）和有表头 Futures 的内存 ZIP 测试。
  * 运行：`pytest tests/test_parser.py tests/test_storage.py -v`（全部 PASSED）。

### Phase 3：当日缺口 REST 补齐与 CLI 封装

* **目标**：实现 `downloader/rest_gap_filler.py` 与 `downloader/cli.py`。
* **精确实现规范**：
  1. **REST 接口映射**：
     * Spot：`GET https://api.binance.com/api/v3/klines`
     * USD-M Futures：`GET https://fapi.binance.com/fapi/v1/klines`
     * COIN-M Futures：`GET https://dapi.binance.com/dapi/v1/klines`
     * 参数：`symbol`, `interval`, `startTime`（毫秒）, `endTime`（毫秒）, `limit=1000`。
  2. **分页拉取循环**：从本地已有最大 `time + 1` 秒（转毫秒）开始，每次取返回的最后一根 `open_time + 1` 毫秒作为下次 `startTime`，直到返回条数 `< 1000` 或达到当前时刻。
  3. **CLI 命令设计（`downloader/cli.py`）**：
     * `sync` 子命令参数：`--market`（默认 `spot`）、`--symbols`（逗号分隔如 `BTCUSDT,ETHUSDT`）、`--interval`（默认 `1m`）、`--start`（`YYYY-MM-DD`）、`--end`（默认今天）、`--out-dir`（默认 `./data`）、`--concurrency`（默认 `8`）、`--include-today/--no-include-today`（默认 `True`）。
     * `inspect` 子命令参数：`--out-dir`（默认 `./data`），用 DuckDB 查询 `parquet/**/*.parquet` 并通过 `rich.table.Table` 打印每个标的的起止 UTC 时间与总根数。
* **验收命令**：
  * 运行全量单元测试：`pytest -v`
  * 真实运行 CLI 拉取少量数据验证（例如 3 天日线）：
    `python -m downloader.cli sync --market spot --symbols BTCUSDT --interval 1d --start 2025-01-01 --end 2025-01-05 --out-dir ./data --no-include-today`
  * 运行检查命令：`python -m downloader.cli inspect --out-dir ./data`（确认输出包含 `BTCUSDT` 且无报错）。