#!/usr/bin/env bash

VERBOSE_LEVEL="${VERBOSE_LEVEL:-normal}"
ARTIFACT_MODE="${ARTIFACT_MODE:-demo}"

case "$VERBOSE_LEVEL" in
  quiet|normal|debug) ;;
  *) VERBOSE_LEVEL="normal" ;;
esac

case "$ARTIFACT_MODE" in
  demo|full) ;;
  *) ARTIFACT_MODE="demo" ;;
esac

_bench_is_debug() {
  [[ "$VERBOSE_LEVEL" == "debug" ]]
}

_bench_is_normal_or_debug() {
  [[ "$VERBOSE_LEVEL" == "normal" || "$VERBOSE_LEVEL" == "debug" ]]
}

artifact_is_demo() {
  [[ "$ARTIFACT_MODE" == "demo" ]]
}

artifact_is_full() {
  [[ "$ARTIFACT_MODE" == "full" ]]
}

log_quiet() {
  echo "$*"
}

log_info() {
  if _bench_is_normal_or_debug; then
    echo "[INFO] $*"
  fi
}

log_debug() {
  if _bench_is_debug; then
    echo "[DEBUG] $*"
  fi
}

log_warn() {
  if _bench_is_normal_or_debug; then
    echo "[WARN] $*" >&2
  fi
}

log_err() {
  echo "[ERROR] $*" >&2
}

stage() {
  log_quiet "[STAGE] $*"
}

run_cmd() {
  local hint=""
  if [[ "${1:-}" == "--hint" ]]; then
    hint="$2"
    shift 2
  fi

  if _bench_is_debug; then
    echo "[CMD] $*"
    set +e
    "$@"
    local rc=$?
    set -e
    if (( rc != 0 )); then
      log_err "命令失败: exit_code=${rc}"
      log_err "cmd=$*"
      if [[ -n "$hint" ]]; then
        log_err "see=$hint"
      fi
    fi
    return $rc
  fi

  local out_file err_file
  out_file="$(mktemp)"
  err_file="$(mktemp)"

  set +e
  "$@" >"$out_file" 2>"$err_file"
  local rc=$?
  set -e

  if (( rc != 0 )); then
    log_err "命令失败: exit_code=${rc}"
    log_err "cmd=$*"
    if [[ -s "$err_file" ]]; then
      log_err "stderr=$(tail -n 20 "$err_file" | tr '\n' ' ' | sed 's/[[:space:]]\+/ /g')"
    elif [[ -s "$out_file" ]]; then
      log_err "stdout=$(tail -n 20 "$out_file" | tr '\n' ' ' | sed 's/[[:space:]]\+/ /g')"
    fi
    if [[ -n "$hint" ]]; then
      log_err "see=$hint"
    fi
  fi

  rm -f "$out_file" "$err_file"

  return $rc
}

print_key_metrics_line() {
  local summary_csv="$1"
  local scope_label="$2"
  python3 - "$summary_csv" "$scope_label" <<'PY'
import csv
import sys
from pathlib import Path

summary_csv = Path(sys.argv[1])
scope_label = sys.argv[2]
if not summary_csv.exists():
    sys.exit(0)

def f(row, key, default="na"):
    v = (row.get(key) or "").strip()
    return v if v else default

rows = []
with summary_csv.open("r", encoding="utf-8", newline="") as fp:
    rows = list(csv.DictReader(fp))

if not rows:
    sys.exit(0)

picked = None
for cand in rows:
    if (cand.get("profile") or "") == "kv_on":
        picked = cand
        break
if picked is None:
    picked = rows[0]

print(
    f"[OK] summary.csv={summary_csv} scope={scope_label} "
    f"kv_hit_rate={f(picked, 'kv_hit_rate')} "
    f"ok_qps={f(picked, 'ok_qps')} "
    f"p95={f(picked, 'p95')} "
    f"p99={f(picked, 'p99')} "
    f"mysql_queries_ps={f(picked, 'mysql_queries_ps')}"
)
PY
}

generate_interview_report() {
  local out_file="$1"
  local experiment_name="$2"
  local ts_tag="$3"
  local workload_label="$4"
  local data_scale="$5"
  local summary_csv="$6"
  local evidence_file="${7:-}"
  local result_root="${8:-}"

  python3 - "$out_file" "$experiment_name" "$ts_tag" "$workload_label" "$data_scale" "$summary_csv" "$evidence_file" "$result_root" <<'PY'
import csv
import re
import sys
from pathlib import Path

out_file = Path(sys.argv[1])
experiment_name = sys.argv[2]
ts_tag = sys.argv[3]
workload_label = sys.argv[4]
data_scale = sys.argv[5]
summary_csv = Path(sys.argv[6])
evidence_file = Path(sys.argv[7]) if sys.argv[7] else None
result_root = sys.argv[8]

def to_float(v):
    try:
        return float(v)
    except Exception:
        return 0.0

rows = []
if summary_csv.exists():
    with summary_csv.open("r", encoding="utf-8", newline="") as fp:
        rows = list(csv.DictReader(fp))

mysql_rows = [r for r in rows if (r.get("profile") or "").strip() == "mysql_only"]
kv_rows = [r for r in rows if (r.get("profile") or "").strip() == "kv_on"]

def avg(rows, key):
    if not rows:
        return 0.0
    vals = [to_float(r.get(key, 0.0)) for r in rows]
    return sum(vals) / len(vals)

qps_ratio_text = "baseline missing"
p95_cmp = "baseline missing"
p99_cmp = "baseline missing"
mysql_drop = "baseline missing"
kv_hit = avg(kv_rows, "kv_hit_rate")
fallback = avg(kv_rows, "fallback_rate")

if mysql_rows and kv_rows:
    mysql_qps = avg(mysql_rows, "ok_qps")
    kv_qps = avg(kv_rows, "ok_qps")
    qps_ratio = (kv_qps / mysql_qps) if mysql_qps > 0 else 0.0
    qps_ratio_text = f"{qps_ratio:.3f}x (kv_on/mysql_only)"

    p95_cmp = f"{avg(mysql_rows, 'p95'):.2f} -> {avg(kv_rows, 'p95'):.2f}"
    p99_cmp = f"{avg(mysql_rows, 'p99'):.2f} -> {avg(kv_rows, 'p99'):.2f}"

    mysql_base = avg(mysql_rows, "mysql_queries_ps")
    mysql_kv = avg(kv_rows, "mysql_queries_ps")
    if mysql_base > 0:
        drop = (mysql_base - mysql_kv) / mysql_base * 100.0
        mysql_drop = f"{drop:.2f}% ({mysql_base:.2f} -> {mysql_kv:.2f})"
    else:
        mysql_drop = "baseline missing"

anchor_line = "anchor_fixed=na"
if evidence_file and evidence_file.exists():
    text = evidence_file.read_text(encoding="utf-8", errors="ignore")
    m_cov = re.search(r"window=\[(-?[0-9]+),(-?[0-9]+)\)", text)
    m_ok = re.search(r"\[DANMAKU_ANCHOR_CHECK\].*ok=([01])", text)
    if m_cov:
        ok_part = f", ok={m_ok.group(1)}" if m_ok else ""
        anchor_line = f"anchor_fixed from/to={m_cov.group(1)}/{m_cov.group(2)}{ok_part}"

lines = [
    f"# Interview Report",
    f"- experiment: {experiment_name} | timestamp: {ts_tag}",
    f"- workload: {workload_label} | scale: {data_scale}",
    f"- qps_ratio: {qps_ratio_text}",
    f"- p95(mysql->kv): {p95_cmp} | p99(mysql->kv): {p99_cmp}",
    f"- mysql_queries_ps_drop: {mysql_drop}",
    f"- kv_evidence: kv_hit_rate={kv_hit:.5f}, fallback_rate={fallback:.5f}, {anchor_line}",
    f"- result_root: {result_root}",
]

out_file.parent.mkdir(parents=True, exist_ok=True)
out_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
PY
}
