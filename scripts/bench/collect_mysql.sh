#!/usr/bin/env bash
set -euo pipefail

MODE="${1:-snapshot}"
shift || true

OUT_FILE=""
LABEL=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out)
      OUT_FILE="$2"
      shift 2
      ;;
    --label)
      LABEL="$2"
      shift 2
      ;;
    *)
      echo "[ERROR] unknown arg: $1" >&2
      exit 1
      ;;
  esac
done

if [[ "$MODE" != "snapshot" ]]; then
  echo "[ERROR] only supports: snapshot" >&2
  exit 1
fi
if [[ -z "$OUT_FILE" ]]; then
  echo "[ERROR] --out required" >&2
  exit 1
fi

MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_USER="${MYSQL_USER:-root}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-123456}"
SLOW_LOG_FILE="${SLOW_LOG_FILE:-}"
MYSQL_PID="${MYSQL_PID:-}"
MYSQL_IO_DEVICE="${MYSQL_IO_DEVICE:-}"

mkdir -p "$(dirname "$OUT_FILE")"

mysql_query() {
  mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "-p$MYSQL_PASSWORD" -Nse "$1"
}

{
  echo "label=$LABEL"
  echo "ts_epoch=$(date +%s)"
  echo "ts_iso=$(date -Iseconds)"

  while read -r k v; do
    [[ -z "$k" ]] && continue
    echo "$k=$v"
  done < <(mysql_query "SHOW GLOBAL STATUS WHERE Variable_name IN ('Questions','Com_select','Com_insert','Com_update','Com_delete','Rows_sent','Rows_examined','Slow_queries','Threads_connected','Threads_running','Queries');")

  if [[ -n "$SLOW_LOG_FILE" && -f "$SLOW_LOG_FILE" ]]; then
    echo "slow_log_lines=$(wc -l < "$SLOW_LOG_FILE")"
  else
    echo "slow_log_lines=-1"
  fi

  pid="$MYSQL_PID"
  if [[ -z "$pid" ]]; then
    pid="$(pgrep -xo mysqld || true)"
  fi

  if [[ -n "$pid" ]]; then
    cpu="$(ps -p "$pid" -o %cpu= | tr -d ' ' || echo "")"
    echo "mysql_pid=$pid"
    echo "mysql_cpu_percent=${cpu:-NA}"
  else
    echo "mysql_pid=NA"
    echo "mysql_cpu_percent=NA"
  fi

  if [[ -n "$MYSQL_IO_DEVICE" ]] && command -v iostat >/dev/null 2>&1; then
    util="$(iostat -dx "$MYSQL_IO_DEVICE" 1 2 | awk '$1=="'"$MYSQL_IO_DEVICE"'" {v=$NF} END{print v}')"
    echo "io_device=$MYSQL_IO_DEVICE"
    echo "io_util_percent=${util:-NA}"
  else
    echo "io_device=${MYSQL_IO_DEVICE:-NA}"
    echo "io_util_percent=NA"
  fi
} > "$OUT_FILE"

echo "[MYSQL] snapshot written: $OUT_FILE"
