#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/bench/_bench_common.sh"

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    log_err "missing command: $1"
    exit 1
  }
}

fail() {
  local reason="$*"
  if [[ -n "${OUT_ROOT:-}" ]]; then
    log_err "[FAIL] reason=${reason} see=${OUT_ROOT}"
  else
    log_err "[FAIL] reason=${reason}"
  fi
  exit 1
}

log() {
  log_info "$*"
}

get_conf_value() {
  local key="$1"
  local file="$2"
  awk -F'=' -v k="$key" '
    $0 ~ /^[[:space:]]*#/ { next }
    index($0, "=") == 0 { next }
    {
      kk=$1
      gsub(/[[:space:]]/, "", kk)
      if (kk == k) {
        vv=$2
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", vv)
        print vv
        exit
      }
    }
  ' "$file"
}

query_hot_timeline_range() {
  local logic_conf="$1"
  shift
  local vids=("$@")
  if (( ${#vids[@]} == 0 )); then
    echo "0 0"
    return 0
  fi

  local mysql_host mysql_port mysql_user mysql_password mysql_db
  mysql_host="$(get_conf_value "mysql_host" "$logic_conf")"
  mysql_port="$(get_conf_value "mysql_port" "$logic_conf")"
  mysql_user="$(get_conf_value "mysql_user" "$logic_conf")"
  mysql_password="$(get_conf_value "mysql_password" "$logic_conf")"
  mysql_db="$(get_conf_value "mysql_db" "$logic_conf")"

  mysql_host="${mysql_host:-127.0.0.1}"
  mysql_port="${mysql_port:-3306}"
  mysql_user="${mysql_user:-root}"
  mysql_db="${mysql_db:-spark_push}"

  local in_list=""
  local v escaped
  for v in "${vids[@]}"; do
    escaped="${v//\'/\'\'}"
    if [[ -n "$in_list" ]]; then
      in_list+=","
    fi
    in_list+="'${escaped}'"
  done

  local sql
  sql="SELECT IFNULL(MIN(timeline_ms),0),IFNULL(MAX(timeline_ms),0) FROM video_danmaku WHERE video_id IN (${in_list});"

  local cmd=(mysql -h"$mysql_host" -P"$mysql_port" -u"$mysql_user" -N -B "$mysql_db" -e "$sql")
  if [[ -n "$mysql_password" ]]; then
    cmd=(mysql -h"$mysql_host" -P"$mysql_port" -u"$mysql_user" -p"$mysql_password" -N -B "$mysql_db" -e "$sql")
  fi

  local row
  row="$("${cmd[@]}" 2>/dev/null | tail -n1 || true)"
  if [[ -z "$row" ]]; then
    echo "0 0"
    return 0
  fi

  local min_ms max_ms
  min_ms="$(awk '{print $1}' <<<"$row")"
  max_ms="$(awk '{print $2}' <<<"$row")"
  if [[ ! "$min_ms" =~ ^[0-9]+$ ]]; then min_ms=0; fi
  if [[ ! "$max_ms" =~ ^[0-9]+$ ]]; then max_ms=0; fi
  echo "$min_ms $max_ms"
}

  query_hot_timeline_map() {
    local logic_conf="$1"
    shift
    local vids=("$@")
    if (( ${#vids[@]} == 0 )); then
    return 0
    fi

    local mysql_host mysql_port mysql_user mysql_password mysql_db
    mysql_host="$(get_conf_value "mysql_host" "$logic_conf")"
    mysql_port="$(get_conf_value "mysql_port" "$logic_conf")"
    mysql_user="$(get_conf_value "mysql_user" "$logic_conf")"
    mysql_password="$(get_conf_value "mysql_password" "$logic_conf")"
    mysql_db="$(get_conf_value "mysql_db" "$logic_conf")"

    mysql_host="${mysql_host:-127.0.0.1}"
    mysql_port="${mysql_port:-3306}"
    mysql_user="${mysql_user:-root}"
    mysql_db="${mysql_db:-spark_push}"

    local in_list=""
    local v escaped
    for v in "${vids[@]}"; do
    escaped="${v//\'/\'\'}"
    if [[ -n "$in_list" ]]; then
      in_list+=","
    fi
    in_list+="'${escaped}'"
    done

    local sql
    sql="SELECT video_id,IFNULL(MIN(timeline_ms),0),IFNULL(MAX(timeline_ms),0),COUNT(*) FROM video_danmaku WHERE video_id IN (${in_list}) GROUP BY video_id;"

    local cmd=(mysql -h"$mysql_host" -P"$mysql_port" -u"$mysql_user" -N -B "$mysql_db" -e "$sql")
    if [[ -n "$mysql_password" ]]; then
    cmd=(mysql -h"$mysql_host" -P"$mysql_port" -u"$mysql_user" -p"$mysql_password" -N -B "$mysql_db" -e "$sql")
    fi

    declare -A m_min=()
    declare -A m_max=()
    declare -A m_cnt=()
    local row rv rmin rmax rcnt
    while IFS=$'\t' read -r rv rmin rmax rcnt; do
    [[ -n "${rv:-}" ]] || continue
    [[ "$rmin" =~ ^[0-9]+$ ]] || rmin=0
    [[ "$rmax" =~ ^[0-9]+$ ]] || rmax=0
    [[ "$rcnt" =~ ^[0-9]+$ ]] || rcnt=0
    m_min["$rv"]="$rmin"
    m_max["$rv"]="$rmax"
    m_cnt["$rv"]="$rcnt"
    done < <("${cmd[@]}" 2>/dev/null || true)

    for v in "${vids[@]}"; do
    echo -e "${v}\t${m_min[$v]:-0}\t${m_max[$v]:-0}\t${m_cnt[$v]:-0}"
    done
  }

  analyze_kv_range_window_hit() {
    local load_log_dir="$1"
    local timeline_map_file="$2"
    local workload_name="$3"
    local backend="$4"
    local out_file="$5"
    local sample_file="$6"
    local expected_to_ms="$7"
    local expected_from_ms="$8"
    local hot_video_id="$9"
    local seed_hot_min_ms="${10}"
    local seed_hot_max_ms="${11}"

    python3 - "$load_log_dir" "$timeline_map_file" "$workload_name" "$backend" "$out_file" "$sample_file" "$expected_to_ms" "$expected_from_ms" "$hot_video_id" "$seed_hot_min_ms" "$seed_hot_max_ms" <<'PY'
if True:
  import glob
  import os
  import re
  import sys

  log_dir, map_file, workload_name, backend, out_file, sample_file, expected_to_ms, expected_from_ms, hot_video_id, seed_hot_min_ms, seed_hot_max_ms = sys.argv[1:12]

  try:
    expected_to = int(expected_to_ms)
  except Exception:
    expected_to = 0
  try:
    expected_from = int(expected_from_ms)
  except Exception:
    expected_from = 0
  try:
    seed_hot_min = int(seed_hot_min_ms)
  except Exception:
    seed_hot_min = 0
  try:
    seed_hot_max = int(seed_hot_max_ms)
  except Exception:
    seed_hot_max = 0

  timeline = {}
  if map_file and os.path.exists(map_file):
    with open(map_file, "r", encoding="utf-8", errors="ignore") as f:
      for line in f:
        line = line.strip()
        if not line or line.startswith("video_id\t"):
          continue
        parts = line.split("\t")
        if len(parts) < 3:
          continue
        vid = parts[0]
        try:
          min_tl = int(parts[1])
          max_tl = int(parts[2])
        except ValueError:
          continue
        timeline[vid] = (min_tl, max_tl)

  pat = re.compile(r"\[DANMAKU_KV_RANGE\].*video=([^ ]+).*win=\[(-?[0-9]+),(-?[0-9]+)\).*kv_count=([0-9]+)")

  total = hit = miss = unknown = 0
  empty_total = empty_hit = empty_miss = empty_unknown = 0
  danmaku_kv_hit_rate = 0.0
  samples = []
  to_samples = []

  danmaku_pat = re.compile(r"\[DANMAKU\].*kv_hit_rate=([0-9.]+)")

  for path in sorted(glob.glob(os.path.join(log_dir, "*.log"))):
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
      for raw in f:
        dm = danmaku_pat.search(raw)
        if dm:
          try:
            danmaku_kv_hit_rate = float(dm.group(1))
          except ValueError:
            pass
        if "[DANMAKU_KV_RANGE]" not in raw:
          continue
        m = pat.search(raw)
        if not m:
          continue
        vid = m.group(1)
        from_ms = int(m.group(2))
        to_ms = int(m.group(3))
        kv_count = int(m.group(4))
        if len(to_samples) < 5:
          to_samples.append(to_ms)
        total += 1

        if vid in timeline:
          min_tl, max_tl = timeline[vid]
          is_hit = (to_ms > min_tl and from_ms <= max_tl)
          if is_hit:
            hit += 1
          else:
            miss += 1
          hit_label = "1" if is_hit else "0"
          min_label = str(min_tl)
          max_label = str(max_tl)
        else:
          unknown += 1
          hit_label = "unknown"
          min_label = "na"
          max_label = "na"

        if kv_count == 0:
          empty_total += 1
          if hit_label == "1":
            empty_hit += 1
          elif hit_label == "0":
            empty_miss += 1
          else:
            empty_unknown += 1
          if len(samples) < 10:
            samples.append(
              f"[DANMAKU_KV_RANGE] workload={workload_name} backend={backend} sample=1 "
              f"video={vid} win=[{from_ms},{to_ms}) min_tl={min_label} max_tl={max_label} hit_window={hit_label} kv_count=0"
            )

  den = total if total > 0 else 1
  hit_rate = hit / den
  anchor_ok = 1
  if expected_to > 0:
    if not to_samples:
      anchor_ok = 0
    else:
      anchor_ok = 1 if all(x == expected_to for x in to_samples) else 0

  sample_to_label = ",".join(str(x) for x in to_samples) if to_samples else "na"

  cov_min = "na"
  cov_max = "na"
  covers_all = 0
  if seed_hot_min > 0 and seed_hot_max > 0:
    hmin, hmax = seed_hot_min, seed_hot_max
    cov_min = str(hmin)
    cov_max = str(hmax)
    if expected_to > expected_from:
      covers_all = 1 if (expected_from <= hmin and expected_to >= hmax) else 0
  elif hot_video_id and hot_video_id in timeline:
    hmin, hmax = timeline[hot_video_id]
    cov_min = str(hmin)
    cov_max = str(hmax)
    if expected_to > expected_from and hmax > 0:
      covers_all = 1 if (expected_from <= hmin and expected_to >= hmax) else 0

  if covers_all == 1 and empty_total > 0:
    coverage_reason = "window_covers_hot_timeline_but_empty_blobs_gt0_suspect_kv_write_or_key_mismatch"
  elif covers_all == 1:
    coverage_reason = "window_covers_hot_timeline"
  else:
    coverage_reason = "window_not_cover_all_hot_timeline"

  lines = [
    f"[DANMAKU_WINDOW_HIT] workload={workload_name} backend={backend} total={total} hit={hit} miss={miss} unknown={unknown} hit_rate={hit_rate:.5f}",
    f"[DANMAKU_WINDOW_HIT_EMPTY] workload={workload_name} backend={backend} empty_total={empty_total} empty_hit={empty_hit} empty_miss={empty_miss} empty_unknown={empty_unknown}",
    f"[DANMAKU_KV_SUMMARY] workload={workload_name} backend={backend} kv_hit_rate={danmaku_kv_hit_rate:.5f} empty_blobs_rate={(empty_total / den):.5f} empty_blobs_pct={(empty_total / den) * 100:.2f} total={total} empty_blobs={empty_total}",
    f"[DANMAKU_ANCHOR_CHECK] workload={workload_name} backend={backend} sample_to_ms={sample_to_label} expected={expected_to} ok={anchor_ok}",
    f"[DANMAKU_WINDOW_COVERAGE] workload={workload_name} backend={backend} hot_video={hot_video_id or 'na'} min_tl={cov_min} max_tl={cov_max} window=[{expected_from},{expected_to}) covers_all={covers_all} reason={coverage_reason}",
  ]

  lines.extend(samples)

  os.makedirs(os.path.dirname(out_file), exist_ok=True)
  with open(out_file, "w", encoding="utf-8") as f:
    for line in lines[:5]:
      f.write(line + "\n")

  os.makedirs(os.path.dirname(sample_file), exist_ok=True)
  with open(sample_file, "w", encoding="utf-8") as f:
    for line in samples:
      f.write(line + "\n")

  for line in lines:
    print(line)
PY
  }

parse_data_json() {
  if [[ -z "${1:-}" ]]; then
    echo "{}"
    return 0
  fi
  jq -c '
    (.data // {}) as $d
    | if ($d|type) == "string" then (($d|fromjson?) // {})
      elif ($d|type) == "object" then $d
      else {}
      end
  ' <<<"$1" 2>/dev/null || echo "{}"
}

probe_danmaku_kv_case() {
  local token="$1"
  local video_id="$2"
  local from_ms="$3"
  local to_ms="$4"
  local limit="$5"
  local case_name="$6"

  local body resp code data kv_count allow_kv kv_hit bad ok
  body="{\"token\":\"${token}\",\"video_id\":\"${video_id}\",\"from_ms\":${from_ms},\"to_ms\":${to_ms},\"limit\":${limit}}"
  resp="$(curl -sS -m 6 -H 'Content-Type: application/json' -X POST "http://${LOGIC_HOST}:${LOGIC_PORT}/api/danmaku/list" -d "$body" || true)"

  code="$(jq -r '.code // -1' <<<"$resp" 2>/dev/null || echo -1)"
  data="$(parse_data_json "$resp")"
  kv_count="$(jq -r '(.danmaku // []) | length' <<<"$data" 2>/dev/null || echo 0)"
  allow_kv="$(jq -r '.allow_kv // false' <<<"$data" 2>/dev/null || echo false)"
  kv_hit="$(jq -r '.kv_hit // false' <<<"$data" 2>/dev/null || echo false)"

  ok=0
  bad="none"
  if [[ "$code" != "0" ]]; then
    bad="code_${code}"
  elif [[ "$kv_count" =~ ^[0-9]+$ ]] && (( kv_count > 0 )); then
    ok=1
  else
    bad="empty"
  fi

  echo "[DANMAKU_KV_PROBE] case=${case_name} video=${video_id} win=[${from_ms},${to_ms}) kv_count=${kv_count} allow_kv=${allow_kv} kv_hit=${kv_hit} ok=${ok} bad=${bad}"
}

ensure_token() {
  local candidate="${1:-}"
  if [[ -n "$candidate" ]]; then
    echo "$candidate"
    return 0
  fi

  local account="${DANMAKU_SEED_ACCOUNT_PREFIX:-kvcache_danmaku_user}_$(date +%s)"
  local password="${DANMAKU_SEED_PASSWORD:-123456}"

  curl -sS -m 6 -H 'Content-Type: application/json' \
    -X POST "http://${LOGIC_HOST}:${LOGIC_PORT}/api/register" \
    -d "{\"account\":\"${account}\",\"password\":\"${password}\",\"name\":\"${account}\"}" >/dev/null || true

  local login_resp
  login_resp="$(curl -sS -m 6 -H 'Content-Type: application/json' \
    -X POST "http://${LOGIC_HOST}:${LOGIC_PORT}/api/login" \
    -d "{\"account\":\"${account}\",\"password\":\"${password}\"}" || true)"

  local code token
  code="$(jq -r '.code // -1' <<<"$login_resp" 2>/dev/null || echo -1)"
  token="$(jq -r '(.data|if type=="string" then (fromjson? // {}) else (. // {}) end).token // empty' <<<"$login_resp" 2>/dev/null || true)"

  [[ "$code" == "0" && -n "$token" ]] || fail "auto token login failed: $login_resp"
  echo "$token"
}

assert_switches() {
  local logic_conf="$1"
  local run_profiles_sh="$2"

  local hot_gate_now
  hot_gate_now="$(get_conf_value "enable_danmaku_hot_gate" "$logic_conf")"

  echo "[ASSERT] run_profiles must control enable_kv_danmaku_list for mysql_only/kv_on"
  grep -q 'set_conf(logic_conf, "enable_kv_danmaku_list", "false")' "$run_profiles_sh" \
    || fail "run_profiles profile=mysql_only missing enable_kv_danmaku_list=false"
  grep -q 'set_conf(logic_conf, "enable_kv_danmaku_list", "true")' "$run_profiles_sh" \
    || fail "run_profiles profile=kv_on missing enable_kv_danmaku_list=true"

  echo "[ASSERT][kv_on] enable_danmaku_hot_gate expected=true; current_logic_conf=${hot_gate_now:-<empty>}"
  [[ "$hot_gate_now" == "true" || "$hot_gate_now" == "1" ]] \
    || fail "kv_on preflight failed: enable_danmaku_hot_gate in logic.conf is not true"
}

redis_exists_hot_key() {
  local vid="$1"
  local key="dm:hot:video:${vid}"
  local out
  out="$("${REDIS_CLI_CMD[@]}" EXISTS "$key" 2>/dev/null | tr -d '\r' | tail -n1 || true)"
  if [[ "$out" =~ ^[0-9]+$ ]]; then
    echo "$out"
  else
    echo "0"
  fi
}

list_probe_fields() {
  local vid="$1"
  local body resp data code_raw
  body="{\"token\":\"${DANMAKU_TOKEN}\",\"video_id\":\"${vid}\",\"from_ms\":${DANMAKU_FROM_MS},\"to_ms\":${DANMAKU_TO_MS},\"limit\":50}"
  resp="$(curl -sS -m 6 -H 'Content-Type: application/json' -X POST "http://${LOGIC_HOST}:${LOGIC_PORT}/api/danmaku/list" -d "$body" || true)"
  data="$(parse_data_json "$resp")"
  code_raw="$(jq -r '.code // -1' <<<"$resp" 2>/dev/null || echo -1)"
  jq -c --argjson code "$code_raw" '
    {
      code: $code,
      allow_kv: (.allow_kv // false),
      kv_hit: (.kv_hit // false),
      read_path: (.read_path // "unknown"),
      danmaku_len: ((.danmaku // []) | length)
    }
  ' <<<"$data"
}

warmup_hot_video() {
  local vid="$1"
  local count="$2"
  local timeline_base now_ms timeline_ms payload send_resp send_code
  log "warmup send start vid=${vid} count=${count}"

  for ((i=1; i<=count; i++)); do
    now_ms="$(date +%s%3N)"
    timeline_base=$(( now_ms % (DANMAKU_TO_MS - DANMAKU_FROM_MS) ))
    timeline_ms=$(( DANMAKU_FROM_MS + timeline_base ))
    payload="{\"token\":\"${DANMAKU_TOKEN}\",\"video_id\":\"${vid}\",\"timeline_ms\":${timeline_ms},\"text\":\"warmup_${i}\"}"
    send_resp="$(curl -sS -m 6 -H 'Content-Type: application/json' -X POST "http://${LOGIC_HOST}:${LOGIC_PORT}/api/danmaku/send" -d "$payload" || true)"
    send_code="$(jq -r '.code // -1' <<<"$send_resp" 2>/dev/null || echo -1)"
    [[ "$send_code" == "0" ]] || fail "warmup send failed vid=${vid} i=${i} resp=${send_resp}"
  done
  log "warmup send done vid=${vid}"

  local deadline_ts
  deadline_ts=$(( $(date +%s) + WARMUP_TIMEOUT_SEC ))
  local redis_exists="0"
  while (( $(date +%s) <= deadline_ts )); do
    redis_exists="$(redis_exists_hot_key "$vid")"
    if [[ "$redis_exists" == "1" ]]; then
      break
    fi
    sleep 1
  done

  deadline_ts=$(( $(date +%s) + WARMUP_TIMEOUT_SEC ))
  local probe='{}'
  local allow_kv="false"
  while (( $(date +%s) <= deadline_ts )); do
    probe="$(list_probe_fields "$vid")"
    allow_kv="$(jq -r '.allow_kv // false' <<<"$probe")"
    if [[ "$allow_kv" == "true" ]]; then
      break
    fi
    sleep 1
  done

  if [[ "$allow_kv" != "true" ]]; then
    log_err "danmaku warmup failed: allow_kv not true within timeout"
    log_err "vid=${vid}"
    log_err "redis_exists(dm:hot:video:${vid})=${redis_exists}"
    log_err "list_probe=${probe}"
    log_err "检查 enable_danmaku_hot_gate/enable_kv_danmaku_list 是否开启、Job 是否消费落 KV"
    exit 1
  fi

  log "warmup confirmed vid=${vid} redis_exists=${redis_exists} probe=${probe}"
}

prepare_runtime_workload() {
  local src="$1"
  local dst="$2"
  jq --argjson from_ms "$DANMAKU_FROM_MS" --argjson to_ms "$DANMAKU_TO_MS" '
    if (.danmaku.enabled // false) then
      .danmaku.from_ms = $from_ms
      | .danmaku.to_ms = $to_ms
      | if ((.danmaku.window_mode // "fixed") == "random_drag") then
          .danmaku.window_ms = (
            ((.danmaku.window_ms | tonumber?) // 30000) as $w
            | if $w <= 0 then 30000
              elif $w > ($to_ms - $from_ms) then ($to_ms - $from_ms)
              else $w
              end
          )
        else . end
    else . end
  ' "$src" > "$dst"
}

print_hot_summary_line() {
  local workload_name="$1"
  shift
  local vids=("$@")
  local row=""
  local probe
  for vid in "${vids[@]}"; do
    probe="$(list_probe_fields "$vid")"
    row+="${vid}:allow_kv=$(jq -r '.allow_kv' <<<"$probe"),kv_hit=$(jq -r '.kv_hit' <<<"$probe"),read_path=$(jq -r '.read_path' <<<"$probe"); "
  done
  echo "[HOTSPOT-SUMMARY] workload=${workload_name} ${row}"
}

TS_TAG="$(date +%Y%m%d_%H%M%S)"
OUT_ROOT_DEFAULT="$ROOT_DIR/results/bench/danmaku_hotspot/${TS_TAG}"
OUT_ROOT="${OUT_ROOT:-$OUT_ROOT_DEFAULT}"
LOGIC_CONF="$ROOT_DIR/conf/logic.conf"
JOB_CONF="$ROOT_DIR/conf/job.conf"
RUN_PROFILES_SH="$ROOT_DIR/scripts/bench/run_profiles.sh"
DEFAULT_WORKLOAD_DIR="$ROOT_DIR/scripts/bench/workloads"
LOGIC_HOST="${LOGIC_HOST:-127.0.0.1}"
LOGIC_PORT="${LOGIC_PORT:-9101}"
WARMUP_TIMEOUT_SEC="${WARMUP_TIMEOUT_SEC:-20}"
DM_VIDEO_COUNT="${DM_VIDEO_COUNT:-2}"
DM_HOT_VIDEO_COUNT="${DM_HOT_VIDEO_COUNT:-1}"
DM_MSG_PER_VIDEO="${DM_MSG_PER_VIDEO:-60}"
DM_SEED_CONCURRENCY="${DM_SEED_CONCURRENCY:-4}"
DM_READ_CONCURRENCY="${DM_READ_CONCURRENCY:-8}"
DM_READ_REQUESTS="${DM_READ_REQUESTS:-1500}"
DM_LIMIT="${DM_LIMIT:-50}"
DM_WINDOW_MS="${DM_WINDOW_MS:-600000}"
DM_ANCHOR_MODE="${DM_ANCHOR_MODE:-fixed_seed_max}"
DM_BARRIER_TIMEOUT_SEC="${DM_BARRIER_TIMEOUT_SEC:-10}"
DM_BARRIER_POLL_MS="${DM_BARRIER_POLL_MS:-200}"

KV_FAVOR_HOT_ONLY="${KV_FAVOR_HOT_ONLY:-1}"
if [[ "$DM_ANCHOR_MODE" == "fixed_seed_max" ]]; then
  KV_FAVOR_ANCHOR_WINDOW="${KV_FAVOR_ANCHOR_WINDOW:-1}"
  KV_FAVOR_FIXED_WINDOW="${KV_FAVOR_FIXED_WINDOW:-1}"
else
  KV_FAVOR_ANCHOR_WINDOW="${KV_FAVOR_ANCHOR_WINDOW:-0}"
  KV_FAVOR_FIXED_WINDOW="${KV_FAVOR_FIXED_WINDOW:-0}"
fi
NOW_MS="$(date +%s%3N)"
DANMAKU_TO_MS="${DANMAKU_TO_MS:-$NOW_MS}"
DANMAKU_FROM_MS="${DANMAKU_FROM_MS:-$((DANMAKU_TO_MS - DM_WINDOW_MS))}"
if (( DANMAKU_FROM_MS < 0 )); then
  DANMAKU_FROM_MS=0
fi

require_cmd jq
require_cmd curl
if [[ "$KV_FAVOR_ANCHOR_WINDOW" == "1" ]]; then
  require_cmd mysql
fi

stage "PRECHECK"

(( DM_VIDEO_COUNT <= 3 )) || fail "DM_VIDEO_COUNT must be <=3 (got ${DM_VIDEO_COUNT})"
(( DM_HOT_VIDEO_COUNT <= 1 )) || fail "DM_HOT_VIDEO_COUNT must be <=1 (got ${DM_HOT_VIDEO_COUNT})"
(( DM_MSG_PER_VIDEO <= 80 )) || fail "DM_MSG_PER_VIDEO must be <=80 (got ${DM_MSG_PER_VIDEO})"
(( DM_READ_CONCURRENCY <= 8 )) || fail "DM_READ_CONCURRENCY must be <=8 (got ${DM_READ_CONCURRENCY})"
(( DM_READ_REQUESTS <= 2000 )) || fail "DM_READ_REQUESTS must be <=2000 (got ${DM_READ_REQUESTS})"

export DANMAKU_SEED_VIDEO_COUNT="${DANMAKU_SEED_VIDEO_COUNT:-$DM_VIDEO_COUNT}"
export DANMAKU_SEED_HOT_VIDEO_COUNT="${DANMAKU_SEED_HOT_VIDEO_COUNT:-$DM_HOT_VIDEO_COUNT}"
export DANMAKU_SEED_MESSAGES_PER_VIDEO="${DANMAKU_SEED_MESSAGES_PER_VIDEO:-$DM_MSG_PER_VIDEO}"
export DANMAKU_SEED_CONCURRENCY="${DANMAKU_SEED_CONCURRENCY:-$DM_SEED_CONCURRENCY}"
export DANMAKU_BARRIER_TIMEOUT_SEC="${DANMAKU_BARRIER_TIMEOUT_SEC:-$DM_BARRIER_TIMEOUT_SEC}"
export DANMAKU_BARRIER_INTERVAL_MS="${DANMAKU_BARRIER_INTERVAL_MS:-$DM_BARRIER_POLL_MS}"
export DANMAKU_SEED_TIMELINE_MODE="${DANMAKU_SEED_TIMELINE_MODE:-incremental_now}"
export DANMAKU_ANCHOR_MODE="${DANMAKU_ANCHOR_MODE:-$DM_ANCHOR_MODE}"

backend_arg="${1:-}"
backends=("mysql_only" "kv_on")
if [[ "$backend_arg" == "mysql_only" || "$backend_arg" == "kv_on" ]]; then
  backends=("$backend_arg")
  shift
elif [[ "$backend_arg" == "all" ]]; then
  shift
fi

if [[ $# -eq 0 ]]; then
  workloads=(
    "scripts/bench/workloads/danmaku_hotspot_50.json"
    "scripts/bench/workloads/danmaku_hotspot_80.json"
    "scripts/bench/workloads/danmaku_hotspot_95.json"
  )
else
  workloads=("$@")
fi

mkdir -p "$OUT_ROOT"
TMP_BASE="$OUT_ROOT"
if artifact_is_demo; then
  TMP_BASE="$OUT_ROOT/.tmp"
fi
mkdir -p "$TMP_BASE"
TMP_WORKLOAD_DIR="$TMP_BASE/_tmp_workloads_${TS_TAG}"
mkdir -p "$TMP_WORKLOAD_DIR"

if [[ "$VERBOSE_LEVEL" == "quiet" ]]; then
  assert_switches "$LOGIC_CONF" "$RUN_PROFILES_SH" >/dev/null
else
  assert_switches "$LOGIC_CONF" "$RUN_PROFILES_SH"
fi

log "OUT_ROOT=$OUT_ROOT"
log "TS_TAG=$TS_TAG"
log "backends=${backends[*]}"
log "workloads=${workloads[*]}"
log "logic=${LOGIC_HOST}:${LOGIC_PORT}"
log "window=[${DANMAKU_FROM_MS},${DANMAKU_TO_MS})"
log "kv_favor_anchor_window=${KV_FAVOR_ANCHOR_WINDOW} kv_favor_hot_only=${KV_FAVOR_HOT_ONLY} kv_favor_fixed_window=${KV_FAVOR_FIXED_WINDOW}"
log_info "[DANMAKU_SMALL_RUN] videos=${DM_VIDEO_COUNT} hot=${DM_HOT_VIDEO_COUNT} per_video=${DM_MSG_PER_VIDEO} read_reqs=${DM_READ_REQUESTS} limit=${DM_LIMIT} window=${DM_WINDOW_MS} seed_c=${DM_SEED_CONCURRENCY} read_c=${DM_READ_CONCURRENCY} anchor=${DM_ANCHOR_MODE}"

runtime_workloads=()
req_template_printed=0
declare -A RUNTIME_HOT_RANGE_MAP=()
for wf in "${workloads[@]}"; do
  wf_resolved=""
  if [[ -f "$wf" ]]; then
    wf_resolved="$wf"
  elif [[ -f "$ROOT_DIR/$wf" ]]; then
    wf_resolved="$ROOT_DIR/$wf"
  elif [[ -f "$DEFAULT_WORKLOAD_DIR/$wf" ]]; then
    wf_resolved="$DEFAULT_WORKLOAD_DIR/$wf"
  fi
  [[ -n "$wf_resolved" ]] || fail "workload not found: $wf"
  log_debug "[WORKLOAD_RESOLVE] input=$wf resolved=$wf_resolved"
  wf="$wf_resolved"

  enabled="$(jq -r '.danmaku.enabled // false' "$wf")"
  if [[ "$enabled" != "true" ]]; then
    fail "workload danmaku not enabled: $wf"
  fi

  mapfile -t hot_videos < <(jq -r '(.danmaku.hot_videos // .danmaku.hot_video_ids // [])[]' "$wf")
  (( ${#hot_videos[@]} > 0 )) || fail "hot_videos empty in workload: $wf"

  token_from_workload="$(jq -r '.danmaku.token // empty' "$wf")"
  token_candidate="${token_from_workload:-${DANMAKU_TOKEN:-${HISTORY_TOKEN:-}}}"

  wf_from_ms="$DANMAKU_FROM_MS"
  wf_to_ms="$DANMAKU_TO_MS"
  hot_min_ms=0
  hot_max_ms=0
  if [[ "$KV_FAVOR_ANCHOR_WINDOW" == "1" ]]; then
    read -r hot_min_ms hot_max_ms < <(query_hot_timeline_range "$LOGIC_CONF" "${hot_videos[@]}")
    if [[ "$hot_max_ms" =~ ^[0-9]+$ ]] && (( hot_max_ms > 0 )); then
      wf_to_ms="$hot_max_ms"
      wf_from_ms=$(( hot_max_ms - DM_WINDOW_MS ))
      if (( wf_from_ms < 0 )); then
        wf_from_ms=0
      fi
    fi
  fi
  log "workload=$(basename "$wf") hot_range=[${hot_min_ms},${hot_max_ms}] query_window=[${wf_from_ms},${wf_to_ms})"

  range_map_file="$TMP_WORKLOAD_DIR/$(basename "$wf").hot_timeline.tsv"
  {
    echo -e "video_id\tmin_tl\tmax_tl\trows"
    query_hot_timeline_map "$LOGIC_CONF" "${hot_videos[@]}"
  } > "$range_map_file"

  dst="$TMP_WORKLOAD_DIR/$(basename "$wf")"
  if [[ -n "$token_candidate" ]]; then
    jq --argjson from_ms "$wf_from_ms" \
       --argjson to_ms "$wf_to_ms" \
       --argjson video_count "$DM_VIDEO_COUNT" \
       --argjson hot_video_count "$DM_HOT_VIDEO_COUNT" \
       --argjson read_reqs "$DM_READ_REQUESTS" \
       --argjson read_concurrency "$DM_READ_CONCURRENCY" \
       --argjson dm_limit "$DM_LIMIT" \
       --argjson dm_window_ms "$DM_WINDOW_MS" \
       --arg anchor_mode "$DM_ANCHOR_MODE" \
       --arg token "$token_candidate" \
       --arg hot_only "$KV_FAVOR_HOT_ONLY" \
       --arg fixed_window "$KV_FAVOR_FIXED_WINDOW" '
      if (.danmaku.enabled // false) then
        (.danmaku.hot_videos // .danmaku.hot_video_ids // []) as $all_hot
        | (.danmaku.cold_videos // .danmaku.cold_video_ids // []) as $all_cold
        | ($all_hot[:($hot_video_count|tonumber)]) as $sel_hot
        | (($video_count|tonumber) - ($sel_hot|length)) as $remain
        | (if $remain > 0 then $all_cold[:$remain] else [] end) as $sel_cold
        | .danmaku.hot_videos = $sel_hot
        | .danmaku.hot_video_ids = $sel_hot
        | .danmaku.cold_videos = $sel_cold
        | .danmaku.cold_video_ids = $sel_cold
        | .danmaku.from_ms = $from_ms
        | .danmaku.to_ms = $to_ms
        | .danmaku.total_requests = $read_reqs
        | .danmaku.io_threads_total = $read_concurrency
        | .danmaku.limit = $dm_limit
        | .danmaku.window_ms = $dm_window_ms
        | .danmaku.token = $token
        | if $hot_only == "1" then
            .danmaku.hot_weight = 100
            | .danmaku.cold_weight = 0
            | .danmaku.hot_gate_on = false
          else . end
        | if $anchor_mode == "fixed_seed_max" then
            .danmaku.window_mode = "fixed"
          else . end
        | if $fixed_window == "1" then
            .danmaku.window_mode = "fixed"
          else . end
        | if ((.danmaku.window_mode // "fixed") == "random_drag") then
            .danmaku.window_ms = (
              ((.danmaku.window_ms | tonumber?) // 30000) as $w
              | if $w <= 0 then 30000
                elif $w > ($to_ms - $from_ms) then ($to_ms - $from_ms)
                else $w
                end
            )
          else . end
      else . end
    ' "$wf" > "$dst"
  else
    jq --argjson from_ms "$wf_from_ms" \
       --argjson to_ms "$wf_to_ms" \
       --argjson video_count "$DM_VIDEO_COUNT" \
       --argjson hot_video_count "$DM_HOT_VIDEO_COUNT" \
       --argjson read_reqs "$DM_READ_REQUESTS" \
       --argjson read_concurrency "$DM_READ_CONCURRENCY" \
       --argjson dm_limit "$DM_LIMIT" \
       --argjson dm_window_ms "$DM_WINDOW_MS" \
       --arg anchor_mode "$DM_ANCHOR_MODE" \
       --arg hot_only "$KV_FAVOR_HOT_ONLY" \
       --arg fixed_window "$KV_FAVOR_FIXED_WINDOW" '
      if (.danmaku.enabled // false) then
        (.danmaku.hot_videos // .danmaku.hot_video_ids // []) as $all_hot
        | (.danmaku.cold_videos // .danmaku.cold_video_ids // []) as $all_cold
        | ($all_hot[:($hot_video_count|tonumber)]) as $sel_hot
        | (($video_count|tonumber) - ($sel_hot|length)) as $remain
        | (if $remain > 0 then $all_cold[:$remain] else [] end) as $sel_cold
        | .danmaku.hot_videos = $sel_hot
        | .danmaku.hot_video_ids = $sel_hot
        | .danmaku.cold_videos = $sel_cold
        | .danmaku.cold_video_ids = $sel_cold
        | .danmaku.from_ms = $from_ms
        | .danmaku.to_ms = $to_ms
        | .danmaku.total_requests = $read_reqs
        | .danmaku.io_threads_total = $read_concurrency
        | .danmaku.limit = $dm_limit
        | .danmaku.window_ms = $dm_window_ms
        | if $hot_only == "1" then
            .danmaku.hot_weight = 100
            | .danmaku.cold_weight = 0
            | .danmaku.hot_gate_on = false
          else . end
        | if $anchor_mode == "fixed_seed_max" then
            .danmaku.window_mode = "fixed"
          else . end
        | if $fixed_window == "1" then
            .danmaku.window_mode = "fixed"
          else . end
        | if ((.danmaku.window_mode // "fixed") == "random_drag") then
            .danmaku.window_ms = (
              ((.danmaku.window_ms | tonumber?) // 30000) as $w
              | if $w <= 0 then 30000
                elif $w > ($to_ms - $from_ms) then ($to_ms - $from_ms)
                else $w
                end
            )
          else . end
      else . end
    ' "$wf" > "$dst"
  fi
  if [[ "$req_template_printed" == "0" ]]; then
    tmpl_video_id="$(jq -r '((.danmaku.hot_videos // .danmaku.hot_video_ids // []) + (.danmaku.cold_videos // .danmaku.cold_video_ids // []))[0] // empty' "$dst")"
    tmpl_from_ms="$(jq -r '.danmaku.from_ms // 0' "$dst")"
    tmpl_to_ms="$(jq -r '.danmaku.to_ms // 0' "$dst")"
    tmpl_limit="$(jq -r '.danmaku.limit // 0' "$dst")"
    log_debug "[DANMAKU_REQ_TEMPLATE] workload=$(basename "$wf") hot_only=${KV_FAVOR_HOT_ONLY} video_id=${tmpl_video_id} from_ms=${tmpl_from_ms} to_ms=${tmpl_to_ms} limit=${tmpl_limit}"
    req_template_printed=1
  fi
  runtime_workloads+=("$dst")
  RUNTIME_HOT_RANGE_MAP["$dst"]="$range_map_file"
done

collect_backend_outputs() {
  local backend="$1"
  local run_dir="$2"
  local result_dir="$3"

  local barrier_file="$result_dir/barrier_report.txt"
  if artifact_is_full; then
    : > "$barrier_file"
  else
    barrier_file=""
  fi

  local multi=0
  if (( ${#runtime_workloads[@]} > 1 )); then
    multi=1
  fi

  for wf in "${runtime_workloads[@]}"; do
    local workload_name
    workload_name="$(jq -r '.name // "unknown"' "$wf")"
    local wf_from_ms wf_to_ms
    wf_from_ms="$(jq -r '.danmaku.from_ms // 0' "$wf")"
    wf_to_ms="$(jq -r '.danmaku.to_ms // 0' "$wf")"
    [[ "$wf_from_ms" =~ ^[0-9]+$ ]] || wf_from_ms=0
    [[ "$wf_to_ms" =~ ^[0-9]+$ ]] || wf_to_ms=0
    local src_profile_dir="$run_dir/$workload_name/$backend"
    [[ -d "$src_profile_dir" ]] || continue
    local map_file="${RUNTIME_HOT_RANGE_MAP[$wf]:-}"
    local hot_video_id
    hot_video_id="$(jq -r '(.danmaku.hot_videos // .danmaku.hot_video_ids // [])[0] // empty' "$wf")"
    local expected_to_ms expected_from_ms
    expected_from_ms="$wf_from_ms"
    expected_to_ms="$wf_to_ms"
    local seed_hot_min_ms seed_hot_max_ms
    seed_hot_min_ms="0"
    seed_hot_max_ms="0"

    local suffix=""
    if (( multi == 1 )); then
      suffix="_${workload_name}"
    fi

    if [[ -f "$src_profile_dir/seed_report_danmaku.json" ]]; then
      local seed_report="$src_profile_dir/seed_report_danmaku.json"
      local hot_max
      hot_max="$(jq -r '
        [(.videos // [])[] | select((.is_hot // false) == true) | (.target_max_timeline // 0)]
        | if length > 0 then max else
            ([ (.videos // [])[] | (.target_max_timeline // 0) ] | if length > 0 then max else 0 end)
          end
      ' "$seed_report")"

      local seed_read_from seed_read_to
      seed_read_from="$(jq -r '.read_window_from_ms // empty' "$seed_report")"
      seed_read_to="$(jq -r '.read_window_to_ms // empty' "$seed_report")"
      if [[ "$seed_read_from" =~ ^[0-9]+$ && "$seed_read_to" =~ ^[0-9]+$ && "$seed_read_to" -gt "$seed_read_from" ]]; then
        wf_from_ms="$seed_read_from"
        wf_to_ms="$seed_read_to"
        expected_from_ms="$seed_read_from"
        expected_to_ms="$seed_read_to"
      fi

      if [[ -n "$hot_video_id" ]]; then
        seed_hot_min_ms="$(jq -r --arg vid "$hot_video_id" '((.videos // []) | map(select(.video_id==$vid)) | .[0].seed_min_timeline) // 0' "$seed_report")"
        seed_hot_max_ms="$(jq -r --arg vid "$hot_video_id" '((.videos // []) | map(select(.video_id==$vid)) | .[0].seed_max_timeline) // 0' "$seed_report")"
      fi

      if [[ "$hot_max" =~ ^[0-9]+$ ]]; then
        if (( hot_max < wf_from_ms || hot_max > wf_to_ms )); then
          log_err "[FAIL] stage=seed/barrier backend=${backend} workload=${workload_name} reason=seed timeline out of query window see=${seed_report}"
          fail "[DANMAKU_WINDOW_ASSERT] seed timeline out of query window"
        else
          log_info "[DANMAKU_WINDOW_ASSERT] status=OK backend=${backend} workload=${workload_name} max_timeline=${hot_max} window=[${wf_from_ms},${wf_to_ms})"
        fi
      else
        log_err "[FAIL] stage=seed/barrier backend=${backend} workload=${workload_name} reason=invalid_hot_max value=${hot_max} see=${seed_report}"
        fail "[DANMAKU_WINDOW_ASSERT] invalid hot max timeline"
      fi
    fi

    if artifact_is_full; then
      [[ -f "$src_profile_dir/seed_report_danmaku.json" ]] && cp "$src_profile_dir/seed_report_danmaku.json" "$result_dir/seed_report_danmaku${suffix}.json"
      [[ -f "$src_profile_dir/smoke_check_report_danmaku.json" ]] && cp "$src_profile_dir/smoke_check_report_danmaku.json" "$result_dir/smoke_check_report${suffix}.json"
    fi

    if [[ -n "$barrier_file" && -f "$src_profile_dir/barrier_report.txt" ]]; then
      {
        echo "### workload=${workload_name}"
        cat "$src_profile_dir/barrier_report.txt"
        echo
      } >> "$barrier_file"
    fi

    if artifact_is_full; then
      local raw_out="$result_dir/raw_metrics${suffix}.tsv"
      {
        echo -e "workload\tworker\tline"
        if ls "$src_profile_dir"/load/*.log >/dev/null 2>&1; then
          grep -hE '\[REPORT\]|\[DANMAKU\]|\[SUMMARY\]' "$src_profile_dir"/load/*.log \
            | awk -v w="$workload_name" 'BEGIN{OFS="\t"} {print w, NR, $0}'
        fi
      } > "$raw_out"
    fi

    if artifact_is_full && [[ -f "$map_file" ]]; then
      cp "$map_file" "$result_dir/hot_timeline_map${suffix}.tsv"
    fi

    if [[ "$backend" == "kv_on" ]] && ls "$src_profile_dir"/load/*.log >/dev/null 2>&1; then
      local window_hit_out="$result_dir/window_hit${suffix}.txt"
      local empty_samples_out="$result_dir/kv_range_empty_samples${suffix}.log"
      if artifact_is_demo; then
        empty_samples_out="$TMP_BASE/kv_range_empty_samples_${backend}${suffix}.log"
      fi
      if _bench_is_debug; then
        analyze_kv_range_window_hit "$src_profile_dir/load" "$map_file" "$workload_name" "$backend" "$window_hit_out" "$empty_samples_out" "$expected_to_ms" "$expected_from_ms" "$hot_video_id" "$seed_hot_min_ms" "$seed_hot_max_ms"
      else
        analyze_kv_range_window_hit "$src_profile_dir/load" "$map_file" "$workload_name" "$backend" "$window_hit_out" "$empty_samples_out" "$expected_to_ms" "$expected_from_ms" "$hot_video_id" "$seed_hot_min_ms" "$seed_hot_max_ms" >/dev/null
      fi

      local probe_out="$result_dir/kv_probe${suffix}.log"
      : > "$probe_out"
      local probe_token
      probe_token="$(jq -r '.danmaku.token // empty' "$wf")"
      probe_token="$(ensure_token "$probe_token")"

      local hot_min hot_max
      hot_min="0"
      hot_max="0"
      if [[ -n "$hot_video_id" && -f "$map_file" ]]; then
        local row
        row="$(awk -F'\t' -v vid="$hot_video_id" '$1==vid {print $0; exit}' "$map_file" || true)"
        if [[ -n "$row" ]]; then
          hot_min="$(awk -F'\t' '{print $2}' <<<"$row")"
          hot_max="$(awk -F'\t' '{print $3}' <<<"$row")"
        fi
      fi
      [[ "$hot_min" =~ ^[0-9]+$ ]] || hot_min=0
      [[ "$hot_max" =~ ^[0-9]+$ ]] || hot_max=0
      if [[ "$seed_hot_min_ms" =~ ^[0-9]+$ ]] && (( seed_hot_min_ms > 0 )); then
        hot_min="$seed_hot_min_ms"
      fi
      if [[ "$seed_hot_max_ms" =~ ^[0-9]+$ ]] && (( seed_hot_max_ms > 0 )); then
        hot_max="$seed_hot_max_ms"
      fi

      local win_span
      win_span=$(( expected_to_ms - expected_from_ms ))
      if (( win_span <= 0 )); then
        win_span=$DM_WINDOW_MS
      fi
      if (( win_span <= 0 )); then
        win_span=600000
      fi

      if [[ -n "$hot_video_id" && "$hot_max" =~ ^[0-9]+$ && "$hot_min" =~ ^[0-9]+$ ]] && (( hot_max > 0 )); then
        if _bench_is_debug; then
          probe_danmaku_kv_case "$probe_token" "$hot_video_id" "$(( hot_max - 5 > 0 ? hot_max - 5 : 0 ))" "$(( hot_max + 1 ))" 20 "tail_small" | tee -a "$probe_out"
          probe_danmaku_kv_case "$probe_token" "$hot_video_id" "$hot_min" "$(( hot_min + 10 ))" 20 "head_small" | tee -a "$probe_out"
          probe_danmaku_kv_case "$probe_token" "$hot_video_id" "$(( hot_max - win_span > 0 ? hot_max - win_span : 0 ))" "$hot_max" 20 "full_window" | tee -a "$probe_out"
        else
          probe_danmaku_kv_case "$probe_token" "$hot_video_id" "$(( hot_max - 5 > 0 ? hot_max - 5 : 0 ))" "$(( hot_max + 1 ))" 20 "tail_small" >> "$probe_out"
          probe_danmaku_kv_case "$probe_token" "$hot_video_id" "$hot_min" "$(( hot_min + 10 ))" 20 "head_small" >> "$probe_out"
          probe_danmaku_kv_case "$probe_token" "$hot_video_id" "$(( hot_max - win_span > 0 ? hot_max - win_span : 0 ))" "$hot_max" 20 "full_window" >> "$probe_out"
        fi
      else
        if _bench_is_debug; then
          echo "[DANMAKU_KV_PROBE] case=tail_small video=${hot_video_id:-na} kv_count=0 ok=0 bad=no_hot_timeline" | tee -a "$probe_out"
          echo "[DANMAKU_KV_PROBE] case=head_small video=${hot_video_id:-na} kv_count=0 ok=0 bad=no_hot_timeline" | tee -a "$probe_out"
          echo "[DANMAKU_KV_PROBE] case=full_window video=${hot_video_id:-na} kv_count=0 ok=0 bad=no_hot_timeline" | tee -a "$probe_out"
        else
          echo "[DANMAKU_KV_PROBE] case=tail_small video=${hot_video_id:-na} kv_count=0 ok=0 bad=no_hot_timeline" >> "$probe_out"
          echo "[DANMAKU_KV_PROBE] case=head_small video=${hot_video_id:-na} kv_count=0 ok=0 bad=no_hot_timeline" >> "$probe_out"
          echo "[DANMAKU_KV_PROBE] case=full_window video=${hot_video_id:-na} kv_count=0 ok=0 bad=no_hot_timeline" >> "$probe_out"
        fi
      fi
    fi
  done

  if [[ -f "$run_dir/summary.csv" ]]; then
    python3 - "$run_dir/summary.csv" "$result_dir/summary.csv" "$backend" <<'PY'
import csv
import sys
from pathlib import Path

src = Path(sys.argv[1])
dst = Path(sys.argv[2])
backend = sys.argv[3]

with src.open("r", encoding="utf-8", newline="") as fp:
    reader = csv.DictReader(fp)
    cols = reader.fieldnames or []
    rows = [r for r in reader if (r.get("profile") or "").strip() == backend]

dst.parent.mkdir(parents=True, exist_ok=True)
with dst.open("w", encoding="utf-8", newline="") as fp:
    writer = csv.DictWriter(fp, fieldnames=cols)
    writer.writeheader()
    for r in rows:
        writer.writerow(r)
PY
  fi
  {
    echo "scenario=danmaku_hotspot"
    echo "backend=${backend}"
    echo "timestamp=${TS_TAG}"
    echo "run_dir=${run_dir}"
    echo "workloads=${workloads[*]}"
    echo "summary_csv=${result_dir}/summary.csv"
    if [[ -n "$barrier_file" ]]; then
      echo "barrier_report=${barrier_file}"
    fi
  } > "$result_dir/summary.txt"

  if _bench_is_normal_or_debug; then
    print_key_metrics_line "$result_dir/summary.csv" "backend=${backend}"
  fi
}

write_config_snapshot() {
  local backend="$1"
  local out_file="$2"
  local run_dir="$3"
  {
    echo "timestamp=${TS_TAG}"
    echo "backend=${backend}"
    echo "logic_host=${LOGIC_HOST}"
    echo "logic_port=${LOGIC_PORT}"
    echo "DANMAKU_FROM_MS=${DANMAKU_FROM_MS}"
    echo "DANMAKU_TO_MS=${DANMAKU_TO_MS}"
    echo "run_dir=${run_dir}"
    echo
    echo "[logic.conf]"
    cat "$LOGIC_CONF"
    echo
    echo "[job.conf]"
    cat "$JOB_CONF"
  } > "$out_file"
}

if [[ ${#backends[@]} -ge 2 ]]; then
  shared_run_dir="$OUT_ROOT/_run_profiles"
  if artifact_is_demo; then
    shared_run_dir="$TMP_BASE/_run_profiles"
  fi
  stage "RUN mysql_only+kv_on"
  log_info "run backends in single pass order=mysql_only,kv_on out=${shared_run_dir}"
  run_cmd --hint "$shared_run_dir" \
    env PROFILE_FILTER="mysql_only,kv_on" \
      RUN_PROFILES_INTERNAL_CALL=1 \
      DANMAKU_FULL_CYCLE=1 \
      OUT_ROOT="$shared_run_dir" \
      VERBOSE_LEVEL="$VERBOSE_LEVEL" \
      ARTIFACT_MODE="$ARTIFACT_MODE" \
      bash "$RUN_PROFILES_SH" "${runtime_workloads[@]}"

  for backend in "${backends[@]}"; do
    backend_dir="$OUT_ROOT/$backend"
    mkdir -p "$backend_dir"
    if artifact_is_full; then
      write_config_snapshot "$backend" "$backend_dir/config_snapshot.txt" "$shared_run_dir"
    fi
    collect_backend_outputs "$backend" "$shared_run_dir" "$backend_dir"
    log_info "[DONE] backend=${backend} result=${backend_dir}"
  done
else
  for backend in "${backends[@]}"; do
    backend_dir="$OUT_ROOT/$backend"
    run_dir="$backend_dir/_run_profiles"
    if artifact_is_demo; then
      run_dir="$TMP_BASE/${backend}_run_profiles"
    fi
    mkdir -p "$backend_dir"
    if artifact_is_full; then
      write_config_snapshot "$backend" "$backend_dir/config_snapshot.txt" "$run_dir"
    fi

    stage "RUN ${backend}"
    log_info "run backend=${backend} out=${backend_dir}"
    run_cmd --hint "$run_dir" \
      env PROFILE_FILTER="$backend" \
        RUN_PROFILES_INTERNAL_CALL=1 \
        DANMAKU_FULL_CYCLE=1 \
        OUT_ROOT="$run_dir" \
        VERBOSE_LEVEL="$VERBOSE_LEVEL" \
        ARTIFACT_MODE="$ARTIFACT_MODE" \
        bash "$RUN_PROFILES_SH" "${runtime_workloads[@]}"

    collect_backend_outputs "$backend" "$run_dir" "$backend_dir"
    log_info "[DONE] backend=${backend} result=${backend_dir}"
  done
fi

if artifact_is_demo; then
  write_config_snapshot "demo" "$OUT_ROOT/config_snapshot.txt" "$TMP_BASE"
fi

combined_root="$OUT_ROOT"
combined_csv="$combined_root/summary_combined.csv"
stage "PARSE"
if [[ ${#backends[@]} -ge 2 ]]; then
  run_cmd --hint "$combined_root" \
  python3 - "$combined_csv" "$OUT_ROOT" <<'PY'
import csv
import sys
from pathlib import Path

combined_csv = Path(sys.argv[1])
out_root = Path(sys.argv[2])
inputs = [out_root / "mysql_only" / "summary.csv", out_root / "kv_on" / "summary.csv"]

cols = None
rows = []
for path in inputs:
  if not path.exists():
    continue
  with path.open("r", encoding="utf-8", newline="") as fp:
    reader = csv.DictReader(fp)
    if cols is None:
      cols = reader.fieldnames or []
    for row in reader:
      rows.append(row)

if cols is None:
  cols = [
    "场景", "profile", "workload", "kv_hit_rate", "fallback_rate",
    "history_kv_hit_rate", "danmaku_kv_hit_rate", "allow_kv_rate", "notes",
    "ok_qps", "total_qps", "error_rate", "p95", "p99",
    "mysql_queries_ps", "rows_examined_ps", "slow_queries_ps",
    "mysql_cpu", "io_util", "wall_sec", "结论一句话"
  ]

combined_csv.parent.mkdir(parents=True, exist_ok=True)
with combined_csv.open("w", encoding="utf-8", newline="") as fp:
  writer = csv.DictWriter(fp, fieldnames=cols)
  writer.writeheader()
  for row in rows:
    writer.writerow(row)
PY

  {
    echo "scenario=danmaku_hotspot"
    echo "timestamp=${TS_TAG}"
    echo "backends=${backends[*]}"
    echo "combined_csv=${combined_csv}"
  } > "$combined_root/summary_combined.txt"

  log_info "[DONE] combined summary: $combined_csv"
else
  first_backend="${backends[0]}"
  src_csv="$OUT_ROOT/$first_backend/summary.csv"
  if [[ -f "$src_csv" ]]; then
    cp "$src_csv" "$combined_csv"
    {
      echo "scenario=danmaku_hotspot"
      echo "timestamp=${TS_TAG}"
      echo "backends=${backends[*]}"
      echo "combined_csv=${combined_csv}"
    } > "$combined_root/summary_combined.txt"
  fi
fi

if [[ -f "$combined_csv" ]]; then
  evidence_file=""
  if [[ -d "$OUT_ROOT/kv_on" ]]; then
    evidence_file="$(find "$OUT_ROOT/kv_on" -maxdepth 1 -type f -name 'window_hit*.txt' | sort | head -n1 || true)"
  fi
  generate_interview_report \
    "$OUT_ROOT/interview_report.md" \
    "danmaku_hotspot" \
    "$TS_TAG" \
    "$(printf '%s' "${workloads[*]}")" \
    "requests=${DM_READ_REQUESTS},concurrency=${DM_READ_CONCURRENCY},limit=${DM_LIMIT}" \
    "$combined_csv" \
    "$evidence_file" \
    "$OUT_ROOT"
fi

if artifact_is_demo; then
  find "$OUT_ROOT" -type f \( -name 'raw_metrics*.tsv' -o -name 'hot_timeline_map*.tsv' -o -name 'seed_report*.json' -o -name 'smoke_check_report*.json' -o -name 'kv_range_empty_samples*.log' -o -name 'barrier_report.txt' -o -name 'mysql_before.log' -o -name 'mysql_after.log' \) -delete || true
  find "$OUT_ROOT" -type d \( -name '_run_profiles' -o -name '_tmp_workloads*' -o -name 'logs_snapshot' \) -prune -exec rm -rf {} + || true
  rm -rf "$TMP_BASE"
fi

stage "DONE"
echo "[DONE] result root: $OUT_ROOT"
