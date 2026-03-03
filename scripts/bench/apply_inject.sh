#!/usr/bin/env bash
set -euo pipefail

TYPE="none"
VALUE=""
STATE_FILE=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --type)
      TYPE="$2"
      shift 2
      ;;
    --value)
      VALUE="$2"
      shift 2
      ;;
    --state-file)
      STATE_FILE="$2"
      shift 2
      ;;
    *)
      echo "[ERROR] unknown arg: $1" >&2
      exit 1
      ;;
  esac
done

if [[ "$TYPE" == "none" ]]; then
  exit 0
fi
if [[ -z "$STATE_FILE" ]]; then
  echo "[ERROR] --state-file required" >&2
  exit 1
fi

MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_USER="${MYSQL_USER:-root}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-123456}"
NETEM_IFACE="${NETEM_IFACE:-lo}"
NETEM_DELAY_MS="${NETEM_DELAY_MS:-20}"

mkdir -p "$(dirname "$STATE_FILE")"

if [[ "$TYPE" == "max_connections" ]]; then
  if [[ -z "$VALUE" ]]; then
    echo "[ERROR] --value required for max_connections" >&2
    exit 1
  fi
  old_val="$(mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "-p$MYSQL_PASSWORD" -Nse "SHOW VARIABLES LIKE 'max_connections';" | awk '{print $2}')"
  mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "-p$MYSQL_PASSWORD" -Nse "SET GLOBAL max_connections=$VALUE;"
  {
    echo "type=max_connections"
    echo "old_value=$old_val"
    echo "new_value=$VALUE"
  } > "$STATE_FILE"
  echo "[INJECT] max_connections: $old_val -> $VALUE"
  exit 0
fi

if [[ "$TYPE" == "tc_delay" ]]; then
  delay_ms="$VALUE"
  if [[ -z "$delay_ms" ]]; then
    delay_ms="$NETEM_DELAY_MS"
  fi
  sudo tc qdisc replace dev "$NETEM_IFACE" root netem delay "${delay_ms}ms"
  {
    echo "type=tc_delay"
    echo "iface=$NETEM_IFACE"
    echo "delay_ms=$delay_ms"
  } > "$STATE_FILE"
  echo "[INJECT] tc netem delay ${delay_ms}ms on $NETEM_IFACE"
  exit 0
fi

echo "[ERROR] unsupported type: $TYPE" >&2
exit 1
