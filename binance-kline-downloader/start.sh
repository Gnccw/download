#!/usr/bin/env bash
# =============================================================================
# Binance 历史 K 线下载器 —— VPS 一键启动脚本
#
# 功能：
#   1. 检查虚拟环境，不存在则自动创建
#   2. 自动安装/更新依赖
#   3. 按下方配置批量下载，逐条实时打印进度
#      - 无数据的标的自动跳过（如 AIDOGE / GODS / FITFI ...）
#      - 小币种自动映射 1000 倍合约名（PEPE -> 1000PEPEUSDT）
#      - 退市/晚上市的标的自动只拉有记录的月份
#   4. 全部 15 个周期：1m 3m 5m 15m 30m 1h 2h 4h 6h 8h 12h 1d 3d 1w 1mo
#   5. zip 转 Parquet 后立即删除，下载期间峰值 ≈ Parquet 累计量（默认 3 批，每批约 4.4 GiB）
#
# 用法：
#   chmod +x start.sh
#   ./start.sh 1                                 # 下载第 1 批（推荐）
#   ./start.sh 2                                 # 下载第 2 批
#   ./start.sh 3                                 # 下载第 3 批
#   ./start.sh                                   # 一次下完全部 119 个标的、全部周期
#   nohup ./start.sh 1 > sync1.log 2>&1 &        # 后台运行
#   tail -f sync1.log                            # 实时查看进度
#   （脚本自带日志：输出同时写入 ./logs/start-<时间>-batch<N>.log，可用 LOG_DIR=... 改目录）
#   BATCHES=4 ./start.sh 1                       # 改用 4 批方案（每批约 2.7 GiB，更省磁盘）
#
# 每批下载完可以用 inspect 查看：
#   python -m downloader.cli inspect --out-dir ./data
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" && pwd)"
cd "$SCRIPT_DIR"

# ---------------- 默认批量任务配置（按需修改） ----------------
MARKET="${MARKET:-futures_um}"
SYMBOLS="${SYMBOLS:-@usdt_perp}"           # @usdt_perp = 预置 USDT 永续清单
INTERVALS="${INTERVALS:-1m 3m 5m 15m 30m 1h 2h 4h 6h 8h 12h 1d 3d 1w 1mo}"  # 全部周期
START="${START:-2021-01-01}"
END="${END:-2025-12-31}"
OUT_DIR="${OUT_DIR:-./data}"
CONCURRENCY="${CONCURRENCY:-8}"
# -------------------------------------------------------------

VENV_DIR="${VENV_DIR:-$SCRIPT_DIR/.venv}"
REQ_FILE="$SCRIPT_DIR/requirements.txt"
STAMP_FILE="$VENV_DIR/.deps-stamp"

info() { printf '\033[36m[start]\033[0m %s\n' "$*"; }
err()  { printf '\033[31m[start]\033[0m %s\n' "$*" >&2; }

# 每次启动先清空数据目录（上一批数据由用户自行转移保存）
if [ -z "$OUT_DIR" ] || [ "$OUT_DIR" = "." ] || [ "$OUT_DIR" = "/" ]; then
  err "OUT_DIR 设置不安全：'$OUT_DIR'，拒绝清空"
  exit 1
fi
if [ -d "$OUT_DIR" ]; then
  info "清空数据目录：$OUT_DIR"
  rm -rf "$OUT_DIR"
fi
mkdir -p "$OUT_DIR"

# ---------------- 日志：控制台照常打印，同时写入 logs/ ----------------
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
mkdir -p "$LOG_DIR"
LOG_TAG="$(date +%Y%m%d-%H%M%S)"
case "${1:-}" in
  [1-4]) LOG_TAG="$LOG_TAG-batch$1" ;;
esac
export START_SH_LOG_FILE="${START_SH_LOG_FILE:-$LOG_DIR/start-$LOG_TAG.log}"
# 用 tee 复制 stdout+stderr；START_SH_LOGGING 防止子进程重复包装
if [ -z "${START_SH_LOGGING:-}" ]; then
  export START_SH_LOGGING=1
  exec > >(tee -a "$START_SH_LOG_FILE") 2>&1
fi
info "日志文件：$START_SH_LOG_FILE"

# 1. 定位系统 Python（优先 python3；要求解释器可实际执行，排除 Windows 商店占位 stub）
SYS_PY=""
for cand in python3 python; do
  if command -v "$cand" >/dev/null 2>&1 && "$cand" -c 'pass' >/dev/null 2>&1; then
    SYS_PY="$cand"
    break
  fi
done
if [ -z "$SYS_PY" ]; then
  err "未找到可用的 python3 / python，请先安装 Python 3.10+"
  exit 1
fi

PY_VER="$("$SYS_PY" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
if ! "$SYS_PY" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)'; then
  err "Python 版本过低：$PY_VER（需要 >= 3.10）"
  exit 1
fi
info "系统 Python：$SYS_PY ($PY_VER)"

# 2. 检查并创建虚拟环境
if [ ! -d "$VENV_DIR" ]; then
  info "未发现虚拟环境，正在创建 $VENV_DIR ..."
  "$SYS_PY" -m venv "$VENV_DIR"
  info "虚拟环境创建完成"
else
  info "已存在虚拟环境：$VENV_DIR"
fi

if [ -x "$VENV_DIR/bin/python" ]; then
  VENV_PY="$VENV_DIR/bin/python"
elif [ -x "$VENV_DIR/Scripts/python.exe" ]; then
  VENV_PY="$VENV_DIR/Scripts/python.exe"
else
  err "虚拟环境中未找到 Python 解释器，请删除 $VENV_DIR 后重试"
  exit 1
fi

# 3. 安装依赖（requirements.txt 有更新时自动重装）
if [ ! -f "$STAMP_FILE" ] || [ "$REQ_FILE" -nt "$STAMP_FILE" ]; then
  info "安装依赖 ..."
  "$VENV_PY" -m pip install --upgrade pip
  "$VENV_PY" -m pip install -r "$REQ_FILE"
  touch "$STAMP_FILE"
  info "依赖安装完成"
else
  info "依赖已就绪"
fi

# 4. 按周期逐个启动下载，实时输出进度
export PYTHONUNBUFFERED=1
export PYTHONIOENCODING=utf-8

BATCHES="${BATCHES:-3}"      # 3 批（默认，zip 即删后 5 GB 磁盘可用）或 4 批
BATCH=""
if [ "$#" -gt 0 ]; then
  case "$1" in
    [1-4])
      BATCH="$1"
      shift
      if [ "$BATCHES" = "3" ]; then
        SYMBOLS="@batch${BATCH}x3"
      else
        SYMBOLS="@batch$BATCH"
      fi
      ;;
  esac
fi

if [ -n "$BATCH" ]; then
  if [ "$BATCHES" = "3" ] && [ "$BATCH" = "4" ]; then
    err "当前为 3 批方案（BATCHES=3），没有第 4 批"
    exit 1
  fi
  info "选择批次 @batch$BATCH（${BATCHES} 批方案）"
  mkdir -p "$OUT_DIR"
  echo "$BATCH" > "$OUT_DIR/.batch"
  if [ "$#" -gt 0 ]; then
    info "额外参数：$*"
  fi
else
  if [ "$#" -gt 0 ]; then
    info "使用命令行参数：$*"
    exec "$VENV_PY" -m downloader.cli sync "$@"
  fi
fi

info "批量任务：market=$MARKET symbols=$SYMBOLS"
info "          区间=$START ~ $END 周期=$INTERVALS 输出=$OUT_DIR"

CONCURRENCY="${CONCURRENCY:-8}"
FAILED_INTERVALS=""
for IV in $INTERVALS; do
  info "========== 批次 ${BATCH:-all} / 周期 $IV =========="
  if ! "$VENV_PY" -m downloader.cli sync \
        --market "$MARKET" \
        --symbols "$SYMBOLS" \
        --interval "$IV" \
        --start "$START" \
        --end "$END" \
        --out-dir "$OUT_DIR" \
        --concurrency "$CONCURRENCY" \
        --live-log; then
    err "周期 $IV 下载失败，继续下一个周期"
    FAILED_INTERVALS="$FAILED_INTERVALS $IV"
  fi
done

if [ -n "$FAILED_INTERVALS" ]; then
  err "以下周期存在失败：$FAILED_INTERVALS"
  exit 1
fi
info "全部完成。查看结果：$VENV_PY -m downloader.cli inspect --out-dir $OUT_DIR"
