#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/bench/_bench_common.sh"
export VERBOSE_LEVEL ARTIFACT_MODE

OUT_ROOT="${OUT_ROOT:-$ROOT_DIR/results/bench/profiles/$(date +%Y%m%d_%H%M%S)}"
WORKLOAD_DIR="$ROOT_DIR/scripts/bench/workloads"
LOGIC_CONF="$ROOT_DIR/conf/logic.conf"
JOB_CONF="$ROOT_DIR/conf/job.conf"
LOGIC_HOST="${LOGIC_HOST:-127.0.0.1}"
LOGIC_PORT="${LOGIC_PORT:-9101}"

if [[ $# -gt 0 ]]; then
    case "$1" in
        mysql_only|kv_on)
            PROFILE_FILTER="${PROFILE_FILTER:-$1}"
            shift
            ;;
        all)
            shift
            ;;
    esac
fi
export PROFILE_FILTER

mkdir -p "$OUT_ROOT"

python3 - "$ROOT_DIR" "$OUT_ROOT" "$LOGIC_CONF" "$JOB_CONF" "$LOGIC_HOST" "$LOGIC_PORT" "$WORKLOAD_DIR" "$@" <<'PY'
import json
import math
import os
import random
import concurrent.futures
import builtins
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

root = Path(sys.argv[1])
out_root = Path(sys.argv[2])
logic_conf = Path(sys.argv[3])
job_conf = Path(sys.argv[4])
logic_host = sys.argv[5]
logic_port = int(sys.argv[6])
workload_dir = Path(sys.argv[7]).resolve()
workload_args = sys.argv[8:]
run_profiles_internal_call = os.environ.get("RUN_PROFILES_INTERNAL_CALL", "0").strip() in ("1", "true", "True")
VERBOSE_LEVEL = os.environ.get("VERBOSE_LEVEL", "normal").strip().lower()
if VERBOSE_LEVEL not in {"quiet", "normal", "debug"}:
    VERBOSE_LEVEL = "normal"
ARTIFACT_MODE = os.environ.get("ARTIFACT_MODE", "demo").strip().lower()
if ARTIFACT_MODE not in {"demo", "full"}:
    ARTIFACT_MODE = "demo"

AUTO_SEED_HOTSPOT = os.environ.get("AUTO_SEED_HOTSPOT", "1").strip() not in ("0", "false", "False")
SEED_MESSAGES_PER_SESSION = max(20, int(os.environ.get("HOTSPOT_SEED_MESSAGES_PER_SESSION", "120")))
SEED_POLL_RETRY = max(1, int(os.environ.get("HOTSPOT_SEED_POLL_RETRY", "20")))
SEED_POLL_INTERVAL_SEC = max(0.2, float(os.environ.get("HOTSPOT_SEED_POLL_INTERVAL_SEC", "0.5")))

profiles = ["mysql_only", "kv_on"]
profile_filter_raw = os.environ.get("PROFILE_FILTER", "").strip()
if profile_filter_raw:
    picked = [s.strip() for s in profile_filter_raw.split(",") if s.strip()]
    invalid = [p for p in picked if p not in profiles]
    if invalid:
        raise SystemExit(f"invalid PROFILE_FILTER profiles: {','.join(invalid)}")
    profiles = picked

orig_logic_conf_text = logic_conf.read_text(encoding="utf-8")
orig_job_conf_text = job_conf.read_text(encoding="utf-8")


def _raw_print(*args, **kwargs):
    return builtins.print(*args, **kwargs)


def _text_of(args) -> str:
    return " ".join(str(x) for x in args)


def _should_emit(text: str) -> bool:
    if VERBOSE_LEVEL == "debug":
        return True
    if VERBOSE_LEVEL == "quiet":
        return text in {
            "[STAGE] PRECHECK",
            "[STAGE] RUN mysql_only",
            "[STAGE] RUN kv_on",
            "[STAGE] PARSE",
            "[STAGE] DONE",
        } or text.startswith(("[DONE]", "[FAIL]", "[ERROR]"))
    return text.startswith(("[STAGE]", "[RUN]", "[OK]", "[DONE]", "[FAIL]", "[ERROR]", "[WARN]"))


def print(*args, **kwargs):
    text = _text_of(args)
    if _should_emit(text):
        return _raw_print(*args, **kwargs)
    return None


def log_quiet(msg: str):
    print(msg)


def log_info(msg: str):
    print(f"[INFO] {msg}")


def log_debug(msg: str):
    if VERBOSE_LEVEL == "debug":
        print(f"[DEBUG] {msg}")


def log_warn(msg: str):
    if VERBOSE_LEVEL in ("normal", "debug"):
        _raw_print(f"[WARN] {msg}", file=sys.stderr)


def log_err(msg: str):
    _raw_print(f"[ERROR] {msg}", file=sys.stderr)


def stage(name: str):
    log_quiet(f"[STAGE] {name}")


def resolve_workload_path(arg: str) -> Path:
    src = Path(arg).expanduser()
    candidates = []
    if src.is_absolute():
        candidates.append(src)
    else:
        candidates.append(src)
        candidates.append(root / src)
        candidates.append(workload_dir / src)

    for c in candidates:
        try:
            if c.is_file():
                resolved = c.resolve()
                print(f"[WORKLOAD_RESOLVE] input={arg} resolved={resolved}")
                return resolved
        except OSError:
            continue
    raise SystemExit(f"workload not found: {arg}, searched={[str(x) for x in candidates]}")


def is_danmaku_hotspot_workload(path: Path) -> bool:
    try:
        cfg = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return False

    scenario = str(cfg.get("scenario", "")).strip()
    name = str(cfg.get("name", path.stem)).strip()
    return scenario == "danmaku_hotspot" or "danmaku_hotspot" in name

if workload_args:
    workload_files = [resolve_workload_path(p) for p in workload_args]
    if not run_profiles_internal_call:
        blocked = [wf for wf in workload_files if is_danmaku_hotspot_workload(wf)]
        if blocked:
            blocked_str = ",".join(str(x) for x in blocked)
            raise SystemExit(
                "run_profiles 已与 run_danmaku_hotspot 功能分离："
                f"检测到 danmaku_hotspot workload={blocked_str}，"
                "请改用 scripts/bench/run_danmaku_hotspot.sh"
            )
else:
    all_workload_files = sorted(workload_dir.glob("*.json"))
    if run_profiles_internal_call:
        workload_files = all_workload_files
    else:
        workload_files = []
        for wf in all_workload_files:
            if is_danmaku_hotspot_workload(wf):
                print(f"[WORKLOAD_SKIP] danmaku hotspot handled by run_danmaku_hotspot: {wf.resolve()}")
                continue
            workload_files.append(wf)
    for wf in workload_files:
        print(f"[WORKLOAD_RESOLVE] input={wf.name} resolved={wf.resolve()}")

if not workload_files:
    raise SystemExit("No workload files found")


def run(cmd, check=True):
    if VERBOSE_LEVEL == "debug":
        print("[CMD]", " ".join(cmd))
        proc = subprocess.run(cmd, cwd=str(root), check=False)
    else:
        proc = subprocess.run(cmd, cwd=str(root), check=False, text=True, capture_output=True)
    if check and proc.returncode != 0:
        log_err(f"命令失败: exit_code={proc.returncode}")
        if VERBOSE_LEVEL != "debug":
            log_err("cmd=" + " ".join(cmd))
            stderr_tail = (proc.stderr or "").strip()
            if stderr_tail:
                log_err("stderr=" + stderr_tail[-400:])
        log_err(f"see={out_root}")
        raise subprocess.CalledProcessError(proc.returncode, cmd)
    return proc


def set_conf(path: Path, key: str, value: str):
    lines = path.read_text(encoding="utf-8").splitlines()
    out = []
    found = False
    for ln in lines:
        s = ln.strip()
        if s.startswith("#") or "=" not in s:
            out.append(ln)
            continue
        k = s.split("=", 1)[0].strip()
        if k == key:
            out.append(f"{key}={value}")
            found = True
        else:
            out.append(ln)
    if not found:
        out.append(f"{key}={value}")
    path.write_text("\n".join(out) + "\n", encoding="utf-8")


def get_conf(path: Path, key: str, default: str = "") -> str:
    if not path.exists():
        return default
    for ln in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = ln.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        if k.strip() == key:
            return v.strip()
    return default


def mysql_cli_cmd() -> list:
    host = get_conf(logic_conf, "mysql_host", "127.0.0.1")
    port = get_conf(logic_conf, "mysql_port", "3306")
    user = get_conf(logic_conf, "mysql_user", "root")
    password = get_conf(logic_conf, "mysql_password", "")
    db = get_conf(logic_conf, "mysql_db", "spark_push")

    cmd = [
        "mysql",
        f"-h{host}",
        f"-P{port}",
        f"-u{user}",
        "-N",
        "-B",
    ]
    if password:
        cmd.append(f"-p{password}")
    cmd.append(db)
    return cmd


def mysql_query_rows(sql: str):
    cmd = mysql_cli_cmd() + ["-e", sql]
    proc = subprocess.run(cmd, cwd=str(root), text=True, capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(
            "mysql query failed, sql=%s, stderr=%s" % (sql, proc.stderr.strip())
        )
    rows = []
    for ln in proc.stdout.splitlines():
        if not ln.strip():
            continue
        cols = ln.rstrip("\n").split("\t")
        rows.append(cols)
    return rows


def mysql_exec(sql: str):
    cmd = mysql_cli_cmd() + ["-e", sql]
    proc = subprocess.run(cmd, cwd=str(root), text=True, capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(
            "mysql exec failed, sql=%s, stderr=%s" % (sql, proc.stderr.strip())
        )


def fetch_active_sessions(limit: int = 256):
    sql = (
        "SELECT session_id,last_msg_seq FROM session "
        "WHERE last_msg_seq > 0 ORDER BY last_msg_seq DESC LIMIT %d" % max(1, limit)
    )
    rows = mysql_query_rows(sql)
    out = []
    for r in rows:
        if len(r) < 2:
            continue
        sid = r[0].strip()
        try:
            last_seq = int(r[1])
        except Exception:
            last_seq = 0
        if sid and last_seq > 0:
            out.append((sid, last_seq))
    return out


def query_session_last_seq_map(session_ids):
    uniq = [s for s in dict.fromkeys(session_ids) if s]
    if not uniq:
        return {}

    in_list = ",".join("'" + s.replace("'", "''") + "'" for s in uniq)
    sql = (
        "SELECT session_id,last_msg_seq FROM session "
        f"WHERE session_id IN ({in_list})"
    )
    rows = mysql_query_rows(sql)
    mp = {}
    for r in rows:
        if len(r) < 2:
            continue
        sid = r[0].strip()
        try:
            last_seq = int(r[1])
        except Exception:
            last_seq = 0
        mp[sid] = last_seq
    return mp


def query_message_max_seq_map(session_ids):
    uniq = [s for s in dict.fromkeys(session_ids) if s]
    if not uniq:
        return {}

    in_list = ",".join("'" + s.replace("'", "''") + "'" for s in uniq)
    sql = (
        "SELECT session_id,IFNULL(MAX(msg_seq),0) FROM message "
        f"WHERE session_id IN ({in_list}) GROUP BY session_id"
    )
    rows = mysql_query_rows(sql)
    mp = {}
    for r in rows:
        if len(r) < 2:
            continue
        sid = r[0].strip()
        try:
            last_seq = int(r[1])
        except Exception:
            last_seq = 0
        mp[sid] = last_seq
    return mp


def looks_placeholder_sid(sid: str) -> bool:
    s = (sid or "").strip()
    if not s:
        return True
    if s.startswith("s_hot_") or s.startswith("s_cold_"):
        return True
    return False


def maybe_resolve_hotspot_sessions(cfg: dict, scenario: str, workload_name: str):
    history_cfg = cfg.get("history") or {}
    if not history_cfg.get("enabled", False):
        return cfg, {}

    hot = list(history_cfg.get("hot_sids", []) or [])
    cold = list(history_cfg.get("cold_sids", []) or [])
    all_sid = [s for s in hot + cold if s]
    sid_last_seq = query_session_last_seq_map(all_sid) if all_sid else {}

    need_auto_fill = False
    if any(looks_placeholder_sid(s) for s in all_sid):
        need_auto_fill = True
    else:
        for s in all_sid:
            if sid_last_seq.get(s, 0) <= 0:
                need_auto_fill = True
                break

    if not need_auto_fill:
        return cfg, sid_last_seq

    want_hot = max(1, len(hot) if hot else 4)
    want_cold = max(1, len(cold) if cold else 8)
    need_total = want_hot + want_cold

    active = fetch_active_sessions(limit=max(need_total * 4, 64))
    if len(active) < need_total and AUTO_SEED_HOTSPOT:
        print(
            f"[INFO] active sessions insufficient ({len(active)}/{need_total}), "
            f"start auto seed for history workload"
        )
        auto_seed_hotspot_sessions(need_total)
        active = fetch_active_sessions(limit=max(need_total * 4, 64))
    if len(active) < need_total:
        raise RuntimeError(
            f"workload={workload_name} scenario={scenario} active sessions not enough: "
            f"need>={need_total}, got={len(active)}. 请先造数（session.last_msg_seq>0）。"
        )

    chosen = [sid for sid, _ in active[:need_total]]
    new_hot = chosen[:want_hot]
    new_cold = chosen[want_hot:want_hot + want_cold]

    history_cfg["hot_sids"] = new_hot
    history_cfg["cold_sids"] = new_cold
    cfg["history"] = history_cfg

    sid_last_seq = {sid: seq for sid, seq in active}
    print(
        f"[INFO] auto-resolved history sessions workload={workload_name} scenario={scenario} "
        f"hot={new_hot} cold={new_cold}"
    )
    return cfg, sid_last_seq


def precheck_history_sessions(cfg: dict, sid_last_seq_seed: dict, profile_dir: Path):
    history_cfg = cfg.get("history") or {}
    if not history_cfg.get("enabled", False):
        return {}

    hot = list(history_cfg.get("hot_sids", []) or [])
    cold = list(history_cfg.get("cold_sids", []) or [])
    all_sid = [s for s in dict.fromkeys(hot + cold) if s]
    if not all_sid:
        raise RuntimeError("history enabled but hot_sids/cold_sids empty")

    sid_last_seq = dict(sid_last_seq_seed or {})
    miss = [s for s in all_sid if s not in sid_last_seq]
    if miss:
        sid_last_seq.update(query_session_last_seq_map(miss))

    missing = []
    non_positive = []
    for sid in all_sid:
        if sid not in sid_last_seq:
            missing.append(sid)
            continue
        if int(sid_last_seq.get(sid, 0)) <= 0:
            non_positive.append((sid, int(sid_last_seq.get(sid, 0))))

    report = profile_dir / "history_precheck.txt"
    lines = []
    lines.append(f"checked={len(all_sid)}")
    for sid in all_sid:
        lines.append(f"{sid}\t{sid_last_seq.get(sid, 'MISSING')}")
    report.write_text("\n".join(lines) + "\n", encoding="utf-8")

    if missing or non_positive:
        detail = []
        if missing:
            detail.append("missing=" + ",".join(missing))
        if non_positive:
            detail.append("non_positive=" + ",".join(f"{s}:{v}" for s, v in non_positive))
        raise RuntimeError(
            "history precheck failed: " + " ; ".join(detail) +
            " ; 请先造数并确保 session.last_msg_seq>0，例如运行 scripts/run_bench.sh 做 seed。"
        )

    print(f"[INFO] history precheck ok, sessions={len(all_sid)} report={report}")
    return {sid: int(sid_last_seq.get(sid, 0)) for sid in all_sid}


def auto_seed_hotspot_sessions(need_total: int):
    seed_msg_cnt = max(20, SEED_MESSAGES_PER_SESSION)
    base_uid = int(os.environ.get("HOTSPOT_SEED_BASE_UID", "900000"))

    for i in range(need_total):
        u1 = base_uid
        u2 = base_uid + i + 1
        sid = f"single:{u1}:{u2}"

        mysql_exec(
            "INSERT INTO `session`(session_id, type, user1_id, user2_id, group_id, last_msg_seq) "
            f"VALUES('{sid}', 0, {u1}, {u2}, 0, {seed_msg_cnt}) "
            "ON DUPLICATE KEY UPDATE "
            "last_msg_seq=IF(last_msg_seq < VALUES(last_msg_seq), VALUES(last_msg_seq), last_msg_seq)"
        )

        values = []
        for seq in range(1, seed_msg_cnt + 1):
            ts_ms = 1700000000000 + seq
            content = '{\"content\":\"hotspot_seed\"}'
            client_mid = f"hot_seed_{i}_{seq}"
            values.append(
                f"('{sid}', {seq}, {u1}, 'text', '{content}', {ts_ms}, '{client_mid}')"
            )

        mysql_exec(
            "INSERT IGNORE INTO message(session_id, msg_seq, sender_id, msg_type, content_json, timestamp_ms, client_msg_id) VALUES " +
            ",".join(values)
        )

    for _ in range(SEED_POLL_RETRY):
        active = fetch_active_sessions(limit=max(need_total * 4, 64))
        if len(active) >= need_total:
            print(
                f"[INFO] auto seed complete, active_sessions={len(active)} need={need_total} "
                f"seed_base_uid={base_uid}"
            )
            return
        time.sleep(SEED_POLL_INTERVAL_SEC)

    active = fetch_active_sessions(limit=max(need_total * 4, 64))
    if len(active) < need_total:
        raise RuntimeError(
            f"auto seed finished but active sessions still insufficient: {len(active)}/{need_total}"
        )


def collect_runtime_logs(profile_dir: Path):
    logs_dir = profile_dir / "logs_snapshot"
    logs_dir.mkdir(parents=True, exist_ok=True)

    candidates = [
        (root / "build" / "logs" / "logic.log", "logic.build.log"),
        (root / "logs" / "logic.log", "logic.root.log"),
        (root / "build" / "logs" / "job.log", "job.build.log"),
        (root / "logs" / "job.log", "job.root.log"),
        (root / "build" / "logs" / "comet.log", "comet.build.log"),
        (root / "logs" / "comet.log", "comet.root.log"),
    ]

    copied_logic = []
    for src, dst_name in candidates:
        if src.exists():
            dst = logs_dir / dst_name
            shutil.copy2(src, dst)
            if "logic" in dst_name:
                copied_logic.append(dst)

    chosen_logic = None
    for p in copied_logic:
        if chosen_logic is None or p.stat().st_mtime > chosen_logic.stat().st_mtime:
            chosen_logic = p

    if chosen_logic is not None:
        shutil.copy2(chosen_logic, profile_dir / "logic.log")
    else:
        (profile_dir / "logic.log").write_text("", encoding="utf-8")


def reset_runtime_logs():
    for p in [
        root / "build" / "logs" / "logic.log",
        root / "build" / "logs" / "job.log",
        root / "build" / "logs" / "comet.log",
        root / "logs" / "logic.log",
        root / "logs" / "job.log",
        root / "logs" / "comet.log",
    ]:
        if p.exists():
            p.write_text("", encoding="utf-8")


def apply_profile(profile: str):
    if profile == "mysql_only":
        set_conf(logic_conf, "disable_kv_history", "true")
        set_conf(logic_conf, "enable_kv_chat_read_time_index", "false")
        set_conf(logic_conf, "enable_kv_danmaku_list", "false")
    elif profile == "kv_on":
        set_conf(logic_conf, "disable_kv_history", "false")
        set_conf(logic_conf, "enable_kv_chat_read_time_index", "true")
        set_conf(logic_conf, "enable_kv_danmaku_list", "true")
    else:
        raise ValueError(f"unknown profile: {profile}")

    set_conf(job_conf, "enable_kv_chat_time_index", "true")
    set_conf(job_conf, "kv_chat_time_index_gray_percent", "100")


def is_full_cycle_workload(cfg: dict, workload_name: str, scenario: str) -> bool:
    if str(workload_name).strip() == "full_cycle_history":
        return True
    if str(scenario).strip() == "full_cycle_history":
        return True
    fc = cfg.get("full_cycle") or {}
    return bool(fc.get("enabled", False))


def env_or_cfg_int(cfg: dict, key: str, env_key: str, default_val: int, min_val: int = 1) -> int:
    v = cfg.get(key, os.environ.get(env_key, default_val))
    try:
        out = int(v)
    except Exception:
        out = int(default_val)
    if out < min_val:
        out = min_val
    return out


def env_or_cfg_float(cfg: dict, key: str, env_key: str, default_val: float, min_val: float = 0.1) -> float:
    v = cfg.get(key, os.environ.get(env_key, default_val))
    try:
        out = float(v)
    except Exception:
        out = float(default_val)
    if out < min_val:
        out = min_val
    return out


def _extract_history_messages(resp: dict):
    data = _extract_data_obj(resp)
    if not isinstance(data, dict):
        return []
    arr = data.get("messages")
    if isinstance(arr, list):
        return arr
    arr = data.get("msgs")
    if isinstance(arr, list):
        return arr
    return []


def _session_max_seq(session_id: str) -> int:
    sid = session_id.replace("'", "''")
    rows = mysql_query_rows(
        f"SELECT IFNULL(MAX(msg_seq),0) FROM message WHERE session_id='{sid}'"
    )
    if not rows or not rows[0]:
        return 0
    try:
        return int(rows[0][0])
    except Exception:
        return 0


def _mysql_quote(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def query_danmaku_message_stats(video_ids):
    uniq = [v for v in dict.fromkeys(video_ids or []) if str(v).strip()]
    if not uniq:
        return {}

    in_list = ",".join(_mysql_quote(v) for v in uniq)
    sql = (
        "SELECT JSON_UNQUOTE(JSON_EXTRACT(content_json,'$.video_id')) AS vid,"
        "COUNT(*),"
        "IFNULL(MAX(CAST(JSON_UNQUOTE(JSON_EXTRACT(content_json,'$.timeline_ms')) AS SIGNED)),0) "
        "FROM message "
        "WHERE msg_type='danmaku' "
        f"AND JSON_UNQUOTE(JSON_EXTRACT(content_json,'$.video_id')) IN ({in_list}) "
        "GROUP BY vid"
    )
    rows = mysql_query_rows(sql)
    out = {v: {"count": 0, "max_timeline": 0} for v in uniq}
    for r in rows:
        if len(r) < 3:
            continue
        vid = (r[0] or "").strip()
        if not vid:
            continue
        try:
            cnt = int(r[1])
        except Exception:
            cnt = 0
        try:
            mx = int(r[2])
        except Exception:
            mx = 0
        out[vid] = {"count": cnt, "max_timeline": mx}
    return out


def query_video_danmaku_stats(video_ids, from_ms=0, to_ms=0):
    uniq = [v for v in dict.fromkeys(video_ids or []) if str(v).strip()]
    if not uniq:
        return {}

    in_list = ",".join(_mysql_quote(v) for v in uniq)
    cond = [f"video_id IN ({in_list})"]
    if int(from_ms) > 0:
        cond.append(f"timeline_ms>={int(from_ms)}")
    if int(to_ms) > 0 and int(to_ms) > int(from_ms):
        cond.append(f"timeline_ms<{int(to_ms)}")
    sql = (
        "SELECT video_id,COUNT(*),IFNULL(MAX(timeline_ms),0) "
        "FROM video_danmaku WHERE " + " AND ".join(cond) + " GROUP BY video_id"
    )
    rows = mysql_query_rows(sql)
    out = {v: {"count": 0, "max_timeline": 0} for v in uniq}
    for r in rows:
        if len(r) < 3:
            continue
        vid = (r[0] or "").strip()
        if not vid:
            continue
        try:
            cnt = int(r[1])
        except Exception:
            cnt = 0
        try:
            mx = int(r[2])
        except Exception:
            mx = 0
        out[vid] = {"count": cnt, "max_timeline": mx}
    return out


def _coerce_int(v, default=0):
    try:
        return int(v)
    except Exception:
        return int(default)


def _extract_code_msg(resp: dict):
    return _coerce_int(resp.get("code", -1), -1), str(resp.get("message", resp.get("msg", "")))


def _ensure_account_login(account: str, password: str):
    try:
        reg_resp = _post_json(
            "/api/register",
            {"account": account, "password": password, "name": account},
            timeout_sec=6.0,
        )
        code, msg = _extract_code_msg(reg_resp)
        if code != 0 and ("exist" not in msg.lower()):
            raise RuntimeError(f"register failed account={account} code={code} msg={msg}")
    except Exception:
        pass

    login_resp = _post_json(
        "/api/login",
        {"account": account, "password": password},
        timeout_sec=6.0,
    )
    code, _ = _extract_code_msg(login_resp)
    if code != 0:
        raise RuntimeError(f"login failed account={account} resp={login_resp}")

    data = _extract_data_obj(login_resp)
    token = str(data.get("token", "")).strip()
    user_id = _coerce_int(data.get("user_id", 0), 0)
    if not token or user_id <= 0:
        raise RuntimeError(f"login missing token/user_id account={account} resp={login_resp}")
    return user_id, token


def _calc_single_session_id(user_a: int, user_b: int) -> str:
    u1 = min(int(user_a), int(user_b))
    u2 = max(int(user_a), int(user_b))
    return f"single:{u1}:{u2}"


def _seed_full_cycle_via_api(workload_name: str,
                             scenario: str,
                             profile: str,
                             seed_report_path: Path,
                             session_count: int,
                             messages_per_session: int,
                             concurrency: int,
                             payload_size: int,
                             account_prefix: str,
                             seed_password: str):
    sender_account = f"{account_prefix}_sender"
    sender_uid, sender_token = _ensure_account_login(sender_account, seed_password)

    base_text = ("fc_seed_" + ("x" * max(0, payload_size)))[:max(8, payload_size)]
    send_retry = max(1, int(os.environ.get("FULL_CYCLE_SEED_SEND_RETRY", "4")))
    send_retry_sleep_ms = max(1, int(os.environ.get("FULL_CYCLE_SEED_SEND_RETRY_SLEEP_MS", "30")))

    def _seed_one_session(idx: int):
        recv_account = f"{account_prefix}_u{idx + 1}"
        recv_uid, _ = _ensure_account_login(recv_account, seed_password)

        session_id = ""
        max_seq = 0
        sent_ok = 0
        fail_cnt = 0
        errors = []

        for i in range(messages_per_session):
            payload = {
                "token": sender_token,
                "to_user_id": int(recv_uid),
                "content": f"{base_text}_{idx + 1}_{i + 1}",
            }

            ok = False
            last_err = ""
            for attempt in range(send_retry):
                try:
                    resp = _post_json("/api/message/send", payload, timeout_sec=6.0)
                    code, msg = _extract_code_msg(resp)
                    if code == 0:
                        data = _extract_data_obj(resp)
                        sid = str(data.get("session_id", "")).strip()
                        if sid:
                            session_id = sid
                        max_seq = max(max_seq, _coerce_int(data.get("msg_seq", 0), 0))
                        sent_ok += 1
                        ok = True
                        break
                    last_err = f"code={code} msg={msg}"
                except Exception as e:
                    last_err = str(e)

                if attempt + 1 < send_retry:
                    time.sleep((send_retry_sleep_ms * (attempt + 1)) / 1000.0)

            if not ok:
                fail_cnt += 1
                if len(errors) < 10:
                    errors.append(f"idx={idx + 1} seq={i + 1} err={last_err}")

        if not session_id:
            session_id = _calc_single_session_id(sender_uid, recv_uid)

        return {
            "session_index": idx + 1,
            "session_id": session_id,
            "sender_user_id": sender_uid,
            "receiver_user_id": recv_uid,
            "target_msg_seq": max_seq,
            "messages_expected": messages_per_session,
            "messages_sent_ok": sent_ok,
            "messages_failed": fail_cnt,
            "errors": errors,
        }

    sessions = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, concurrency)) as ex:
        futures = [ex.submit(_seed_one_session, i) for i in range(max(1, session_count))]
        for f in concurrent.futures.as_completed(futures):
            sessions.append(f.result())

    sessions.sort(key=lambda x: int(x.get("session_index", 0)))
    sid_list = [str(s.get("session_id", "")).strip() for s in sessions if str(s.get("session_id", "")).strip()]
    db_max = query_message_max_seq_map(sid_list)
    for s in sessions:
        sid = str(s.get("session_id", "")).strip()
        s["target_msg_seq"] = max(
            _coerce_int(s.get("target_msg_seq", 0), 0),
            _coerce_int(db_max.get(sid, 0), 0),
        )

    report = {
        "workload": workload_name,
        "scenario": scenario,
        "profile": profile,
        "account_prefix": account_prefix,
        "sender_account": sender_account,
        "sender_user_id": sender_uid,
        "sender_token": sender_token,
        "session_count": max(1, session_count),
        "messages_per_session": max(1, messages_per_session),
        "concurrency": max(1, concurrency),
        "payload_size": max(1, payload_size),
        "sessions": sessions,
    }
    seed_report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[FULL_CYCLE] seed report written: {seed_report_path} sessions={len(sessions)}")


def _wait_full_cycle_persist_mysql(seed_report_path: Path,
                                   barrier_report_path: Path,
                                   timeout_sec: int,
                                   interval_ms: int):
    require_session_sync = os.environ.get("FULL_CYCLE_BARRIER_REQUIRE_SESSION", "0").strip() in ("1", "true", "True")
    seed_report = json.loads(seed_report_path.read_text(encoding="utf-8"))
    sessions = list(seed_report.get("sessions") or [])
    sid_target = {}
    for s in sessions:
        sid = str(s.get("session_id", "")).strip()
        if not sid:
            continue
        sid_target[sid] = max(sid_target.get(sid, 0), _coerce_int(s.get("target_msg_seq", 0), 0))

    if not sid_target:
        raise RuntimeError(f"seed report has no session targets: {seed_report_path}")

    deadline = time.time() + max(1, int(timeout_sec))
    last_checks = []
    barrier_ok = False

    while time.time() <= deadline:
        sids = list(sid_target.keys())
        msg_max = query_message_max_seq_map(sids)
        sess_max = query_session_last_seq_map(sids)

        checks = []
        all_ok = True
        for sid in sids:
            target = _coerce_int(sid_target.get(sid, 0), 0)
            m = _coerce_int(msg_max.get(sid, 0), 0)
            s = _coerce_int(sess_max.get(sid, 0), 0)
            ok_message = (m >= target)
            ok_session = (s >= target)
            ok = ok_message and (ok_session if require_session_sync else True)
            checks.append({
                "session_id": sid,
                "target_msg_seq": target,
                "message_max_seq": m,
                "session_last_msg_seq": s,
                "ok_message": bool(ok_message),
                "ok_session": bool(ok_session),
                "ok": bool(ok),
            })
            if not ok:
                all_ok = False

        last_checks = checks
        if all_ok:
            barrier_ok = True
            break
        time.sleep(max(50, int(interval_ms)) / 1000.0)

    report = {
        "barrier_ok": bool(barrier_ok),
        "require_session_sync": bool(require_session_sync),
        "timeout_sec": int(timeout_sec),
        "interval_ms": int(interval_ms),
        "checks": last_checks,
    }
    barrier_report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    if not barrier_ok:
        bad = [x for x in last_checks if not bool(x.get("ok", False))]
        bad_ids = ",".join(str(x.get("session_id", "")) for x in bad[:8])
        raise RuntimeError(
            f"full_cycle barrier timeout sessions={bad_ids} report={barrier_report_path}"
        )

    if not require_session_sync:
        unsynced = [x for x in last_checks if bool(x.get("ok_message", False)) and not bool(x.get("ok_session", False))]
        if unsynced:
            print(f"[FULL_CYCLE][WARN] session.last_msg_seq lagging, unsynced_sessions={len(unsynced)}")

    print(f"[FULL_CYCLE] barrier ok report={barrier_report_path}")


def run_full_cycle_seed_barrier_smoke(cfg: dict,
                                      workload_name: str,
                                      scenario: str,
                                      profile: str,
                                      profile_dir: Path):
    full_cfg = cfg.get("full_cycle") or {}
    seed_report_path = profile_dir / "seed_report.json"
    barrier_report_path = profile_dir / "barrier_report.json"
    smoke_report_path = profile_dir / "smoke_check_report.json"

    session_count = env_or_cfg_int(full_cfg, "session_count", "FULL_CYCLE_SESSION_COUNT", 12, 1)
    messages_per_session = env_or_cfg_int(full_cfg, "messages_per_session", "FULL_CYCLE_MESSAGES_PER_SESSION", 80, 1)
    concurrency = env_or_cfg_int(full_cfg, "concurrency", "FULL_CYCLE_SEED_CONCURRENCY", 4, 1)
    payload_size = env_or_cfg_int(full_cfg, "payload_size", "FULL_CYCLE_PAYLOAD_SIZE", 32, 1)
    barrier_timeout_sec = env_or_cfg_int(full_cfg, "barrier_timeout_sec", "FULL_CYCLE_BARRIER_TIMEOUT_SEC", 120, 1)
    barrier_interval_ms = env_or_cfg_int(full_cfg, "barrier_interval_ms", "FULL_CYCLE_BARRIER_INTERVAL_MS", 500, 50)
    smoke_k = env_or_cfg_int(full_cfg, "smoke_k", "FULL_CYCLE_SMOKE_K", 5, 1)
    smoke_limit = env_or_cfg_int(full_cfg, "smoke_limit", "FULL_CYCLE_SMOKE_LIMIT", 1, 1)
    smoke_strict = os.environ.get("FULL_CYCLE_SMOKE_STRICT", str(full_cfg.get("smoke_strict", 1))).strip() not in ("0", "false", "False")
    account_prefix = str(full_cfg.get("account_prefix", os.environ.get("FULL_CYCLE_ACCOUNT_PREFIX", "fc_bench"))).strip() or "fc_bench"
    seed_password = str(full_cfg.get("password", os.environ.get("FULL_CYCLE_PASSWORD", "123456"))).strip() or "123456"

    seed_script = root / "scripts" / "seed_via_send_api.sh"
    if seed_script.exists():
        run([
            "bash",
            str(seed_script),
            "--logic-host", logic_host,
            "--logic-port", str(logic_port),
            "--session-count", str(session_count),
            "--messages-per-session", str(messages_per_session),
            "--concurrency", str(concurrency),
            "--payload-size", str(payload_size),
            "--account-prefix", account_prefix,
            "--password", seed_password,
            "--out", str(seed_report_path),
        ], check=True)
    else:
        print(f"[WARN] missing {seed_script}, use inline seed fallback")
        _seed_full_cycle_via_api(
            workload_name=workload_name,
            scenario=scenario,
            profile=profile,
            seed_report_path=seed_report_path,
            session_count=session_count,
            messages_per_session=messages_per_session,
            concurrency=concurrency,
            payload_size=payload_size,
            account_prefix=account_prefix,
            seed_password=seed_password,
        )

    seed_report = json.loads(seed_report_path.read_text(encoding="utf-8"))
    sessions = list(seed_report.get("sessions") or [])
    seeded_sids = [str(x.get("session_id", "")).strip() for x in sessions if str(x.get("session_id", "")).strip()]
    if not seeded_sids:
        raise RuntimeError(f"full_cycle seed returned empty sessions workload={workload_name} scenario={scenario} profile={profile}")

    history_cfg = cfg.get("history") or {}
    history_cfg["enabled"] = True
    history_cfg["hot_sids"] = seeded_sids
    history_cfg["cold_sids"] = []
    history_cfg["hot_weight"] = 100
    history_cfg["cold_weight"] = 0
    history_cfg["anchor_mode"] = "seq"
    history_cfg["anchor_seq"] = 0
    history_cfg["anchor_ts_ms"] = 0
    history_cfg["anchor_seq_exclusive"] = 0
    if seed_report.get("sender_token"):
        history_cfg["token"] = str(seed_report.get("sender_token"))
    cfg["history"] = history_cfg

    barrier_script = root / "scripts" / "wait_persist_mysql.sh"
    if barrier_script.exists():
        run([
            "bash",
            str(barrier_script),
            "--logic-conf", str(logic_conf),
            "--seed-report", str(seed_report_path),
            "--timeout-sec", str(barrier_timeout_sec),
            "--interval-ms", str(barrier_interval_ms),
            "--out", str(barrier_report_path),
        ], check=True)
    else:
        print(f"[WARN] missing {barrier_script}, use inline barrier fallback")
        _wait_full_cycle_persist_mysql(
            seed_report_path=seed_report_path,
            barrier_report_path=barrier_report_path,
            timeout_sec=barrier_timeout_sec,
            interval_ms=barrier_interval_ms,
        )

    rng = random.Random(20260302)
    picks = seeded_sids.copy()
    rng.shuffle(picks)
    picks = picks[:min(smoke_k, len(picks))]

    token = str(history_cfg.get("token", "")).strip()
    failures = []
    checks = []
    target_map = {}
    for ent in sessions:
        sid = str(ent.get("session_id", "")).strip()
        if not sid:
            continue
        try:
            target_map[sid] = int(ent.get("target_msg_seq", 0))
        except Exception:
            target_map[sid] = 0

    for sid in picks:
        target_seq = int(target_map.get(sid, 0))
        mysql_max = _session_max_seq(sid)
        payload = {
            "token": token,
            "session_id": sid,
            "anchor_seq": 0,
            "limit": smoke_limit,
        }
        resp = _post_json("/api/session/history", payload, timeout_sec=6.0)
        code = int(resp.get("code", -1))
        msgs = _extract_history_messages(resp) if code == 0 else []
        count = len(msgs)

        last_seq = 0
        if count > 0 and isinstance(msgs[-1], dict):
            try:
                last_seq = int(msgs[-1].get("msg_seq", 0))
            except Exception:
                last_seq = 0

        ok = (code == 0) and (count > 0) and ((last_seq == mysql_max) or (last_seq >= target_seq))
        row = {
            "session_id": sid,
            "target_seq": target_seq,
            "mysql_max_seq": mysql_max,
            "history_count": count,
            "history_last_seq": last_seq,
            "history_code": code,
            "ok": bool(ok),
        }
        checks.append(row)
        if not ok:
            failures.append(row)

    smoke_report = {
        "workload": workload_name,
        "scenario": scenario,
        "profile": profile,
        "sample_k": len(picks),
        "smoke_limit": smoke_limit,
        "strict": bool(smoke_strict),
        "checks": checks,
        "failures": failures,
    }
    smoke_report_path.write_text(json.dumps(smoke_report, ensure_ascii=False, indent=2), encoding="utf-8")

    if failures and smoke_strict:
        fail_ids = ",".join(x["session_id"] for x in failures)
        raise RuntimeError(f"full_cycle smoke check failed sessions={fail_ids} report={smoke_report_path}")

    sid_last_seq_seed = query_message_max_seq_map(seeded_sids)
    return cfg, sid_last_seq_seed


def _extract_danmaku_rows(resp: dict):
    data = _extract_data_obj(resp)
    if not isinstance(data, dict):
        return []
    arr = data.get("danmaku")
    return arr if isinstance(arr, list) else []


def _extract_danmaku_flags(resp: dict):
    data = _extract_data_obj(resp)
    if not isinstance(data, dict):
        return False, False, "unknown"
    allow_kv = bool(data.get("allow_kv", False))
    kv_hit = bool(data.get("kv_hit", False))
    read_path = str(data.get("read_path", "unknown"))
    return allow_kv, kv_hit, read_path


def is_danmaku_full_cycle_workload(cfg: dict, workload_name: str, scenario: str) -> bool:
    danmaku_cfg = cfg.get("danmaku") or {}
    if not bool(danmaku_cfg.get("enabled", False)):
        return False

    explicit = cfg.get("danmaku_full_cycle") or {}
    if bool(explicit.get("enabled", False)):
        return True

    env_on = os.environ.get("DANMAKU_FULL_CYCLE", "0").strip() not in ("0", "false", "False")
    if not env_on:
        return False

    if str(scenario).strip() == "danmaku_hotspot":
        return True
    if "danmaku_hotspot" in str(workload_name).strip():
        return True
    return True


def run_danmaku_seed_barrier_smoke(cfg: dict,
                                   workload_name: str,
                                   scenario: str,
                                   profile: str,
                                   profile_dir: Path,
                                   danmaku_token: str):
    danmaku_cfg = cfg.get("danmaku") or {}
    hot, cold = normalize_video_buckets(danmaku_cfg)
    all_videos = [v for v in dict.fromkeys(hot + cold) if v]
    if not all_videos:
        raise RuntimeError("danmaku seed requires non-empty hot/cold videos")

    video_count = env_or_cfg_int(danmaku_cfg, "seed_video_count", "DANMAKU_SEED_VIDEO_COUNT", len(all_videos), 1)
    hot_video_count = env_or_cfg_int(danmaku_cfg, "seed_hot_video_count", "DANMAKU_SEED_HOT_VIDEO_COUNT", len(hot) if hot else 1, 1)
    messages_per_video = env_or_cfg_int(danmaku_cfg, "seed_messages_per_video", "DANMAKU_SEED_MESSAGES_PER_VIDEO", 30, 1)
    seed_concurrency = env_or_cfg_int(danmaku_cfg, "seed_concurrency", "DANMAKU_SEED_CONCURRENCY", 8, 1)
    payload_size = env_or_cfg_int(danmaku_cfg, "seed_payload_size", "DANMAKU_SEED_PAYLOAD_SIZE", 48, 1)
    barrier_timeout_sec = env_or_cfg_int(danmaku_cfg, "seed_barrier_timeout_sec", "DANMAKU_BARRIER_TIMEOUT_SEC", 180, 1)
    barrier_interval_ms = env_or_cfg_int(danmaku_cfg, "seed_barrier_interval_ms", "DANMAKU_BARRIER_INTERVAL_MS", 500, 50)
    smoke_k = env_or_cfg_int(danmaku_cfg, "smoke_k", "DANMAKU_SMOKE_K", 4, 1)
    smoke_limit = env_or_cfg_int(danmaku_cfg, "smoke_limit", "DANMAKU_SMOKE_LIMIT", 50, 1)
    smoke_strict = os.environ.get("DANMAKU_SMOKE_STRICT", "1").strip() not in ("0", "false", "False")
    timeline_mode = str(danmaku_cfg.get("seed_timeline_mode", os.environ.get("DANMAKU_SEED_TIMELINE_MODE", "same_minute"))).strip() or "same_minute"
    if timeline_mode not in ("same_minute", "uniform", "incremental_now"):
        timeline_mode = "same_minute"

    selected_hot = hot[:max(1, min(hot_video_count, len(hot)))] if hot else []
    selected = list(selected_hot)
    remain = max(0, video_count - len(selected))
    for v in cold:
        if remain <= 0:
            break
        selected.append(v)
        remain -= 1
    for v in hot:
        if remain <= 0:
            break
        if v in selected:
            continue
        selected.append(v)
        remain -= 1
    if not selected:
        selected = all_videos[:1]

    threshold = 0
    try:
        threshold = int(get_conf(logic_conf, "danmaku_hot_threshold_per_min", "0") or "0")
    except Exception:
        threshold = 0

    hot_boost = os.environ.get("DANMAKU_SEED_HOT_BY_THRESHOLD", "1").strip() not in ("0", "false", "False")
    per_video_target_delta = {}
    for v in selected:
        target = messages_per_video
        if hot_boost and v in selected_hot and threshold > 0:
            target = max(target, threshold + 1)
        per_video_target_delta[v] = target

    before_msg_stats = query_danmaku_message_stats(selected)
    now_ms = int(time.time() * 1000)
    minute_start = (now_ms // 60000) * 60000
    from_ms = int(danmaku_cfg.get("from_ms", 0) or 0)
    to_ms = int(danmaku_cfg.get("to_ms", 0) or 0)
    if to_ms <= from_ms:
        from_ms = 0
        to_ms = 600000

    text_prefix = os.environ.get("DANMAKU_SEED_TEXT_PREFIX", "seed_dm")
    base_text = (text_prefix + "_" + ("x" * max(0, payload_size)))[:max(8, payload_size)]

    plan = []
    seed_seq = 0
    expected_after = {}
    for v in selected:
        base = before_msg_stats.get(v, {"count": 0, "max_timeline": 0})
        before_count = int(base.get("count", 0))
        before_max = int(base.get("max_timeline", 0))
        n = int(per_video_target_delta.get(v, messages_per_video))
        gen_max = before_max
        gen_min = 0
        for i in range(n):
            if timeline_mode == "same_minute":
                timeline = minute_start + (i % 60000)
            elif timeline_mode == "uniform":
                span = max(1, to_ms - from_ms)
                timeline = from_ms + (i % span)
            else:
                timeline = now_ms + seed_seq
                seed_seq += 1
            if timeline <= 0:
                timeline = now_ms + i
            if gen_min <= 0:
                gen_min = timeline
            else:
                gen_min = min(gen_min, timeline)
            gen_max = max(gen_max, timeline)
            plan.append({
                "video_id": v,
                "timeline_ms": int(timeline),
                "text": f"{base_text}_{v}_{i+1}",
            })
        expected_after[v] = {
            "before_count": before_count,
            "before_max_timeline": before_max,
            "seed_count": n,
            "seed_min_timeline": int(gen_min if gen_min > 0 else before_max),
            "seed_max_timeline": int(gen_max),
            "target_count": before_count + n,
            "target_max_timeline": int(gen_max),
            "seed_delta": n,
        }

    errors = []
    seed_max_retry = env_or_cfg_int(danmaku_cfg, "seed_send_retry", "DANMAKU_SEED_SEND_RETRY", 8, 1)
    seed_retry_sleep_ms = env_or_cfg_int(danmaku_cfg, "seed_send_retry_sleep_ms", "DANMAKU_SEED_SEND_RETRY_SLEEP_MS", 30, 1)

    def _send_one(row):
        payload = {
            "token": danmaku_token,
            "video_id": row["video_id"],
            "timeline_ms": int(row["timeline_ms"]),
            "text": row["text"],
        }
        dup_markers = (
            "Duplicate entry",
            "uk_session_seq",
            "duplicate key",
        )

        for attempt in range(seed_max_retry):
            try:
                resp = _post_json("/api/danmaku/send", payload, timeout_sec=6.0)
                code = int(resp.get("code", -1))
                if code == 0:
                    return True, ""

                msg = str(resp.get("message", ""))
                is_dup = any(x in msg for x in dup_markers)
                if is_dup and attempt + 1 < seed_max_retry:
                    time.sleep((seed_retry_sleep_ms * (attempt + 1)) / 1000.0)
                    continue

                return False, f"send_fail video={row['video_id']} code={code} resp={resp}"
            except Exception as e:
                if attempt + 1 < seed_max_retry:
                    time.sleep((seed_retry_sleep_ms * (attempt + 1)) / 1000.0)
                    continue
                return False, f"send_exception video={row['video_id']} err={e}"

        return False, f"send_retry_exhausted video={row['video_id']}"

    with concurrent.futures.ThreadPoolExecutor(max_workers=seed_concurrency) as ex:
        futures = [ex.submit(_send_one, row) for row in plan]
        for f in concurrent.futures.as_completed(futures):
            ok, msg = f.result()
            if not ok and len(errors) < 20:
                errors.append(msg)

    if errors:
        raise RuntimeError("danmaku seed via api failed: " + " | ".join(errors[:5]))

    seed_report_path = profile_dir / "seed_report_danmaku.json"
    seed_report = {
        "workload": workload_name,
        "scenario": scenario,
        "profile": profile,
        "token_len": len(danmaku_token),
        "timeline_mode": timeline_mode,
        "seed_concurrency": seed_concurrency,
        "payload_size": payload_size,
        "videos": [
            {
                "video_id": v,
                **expected_after[v],
                "is_hot": bool(v in selected_hot),
            }
            for v in selected
        ],
    }
    seed_report_path.write_text(json.dumps(seed_report, ensure_ascii=False, indent=2), encoding="utf-8")

    deadline = time.time() + barrier_timeout_sec
    barrier_ok = False
    last_stats = {}
    while time.time() <= deadline:
        cur = query_danmaku_message_stats(selected)
        all_ok = True
        for v in selected:
            c = int(cur.get(v, {}).get("count", 0))
            mx = int(cur.get(v, {}).get("max_timeline", 0))
            tgt = expected_after[v]
            if c < int(tgt["target_count"]) or mx < int(tgt["target_max_timeline"]):
                all_ok = False
                break
        last_stats = cur
        if all_ok:
            barrier_ok = True
            break
        time.sleep(barrier_interval_ms / 1000.0)

    barrier_lines = [
        f"workload={workload_name}",
        f"scenario={scenario}",
        f"profile={profile}",
        f"barrier_ok={1 if barrier_ok else 0}",
        f"timeout_sec={barrier_timeout_sec}",
    ]
    for v in selected:
        cur = last_stats.get(v, {"count": 0, "max_timeline": 0})
        tgt = expected_after[v]
        barrier_lines.append(
            f"video={v}\tcount={int(cur.get('count', 0))}/{int(tgt['target_count'])}"
            f"\tmax_timeline={int(cur.get('max_timeline', 0))}/{int(tgt['target_max_timeline'])}"
        )
    barrier_report_path = profile_dir / "barrier_report.txt"
    barrier_report_path.write_text("\n".join(barrier_lines) + "\n", encoding="utf-8")

    if not barrier_ok:
        raise RuntimeError(f"danmaku barrier timeout profile={profile} report={barrier_report_path}")

    hot_probe_video = selected_hot[0] if selected_hot else selected[0]
    hot_seed_max = int(expected_after.get(hot_probe_video, {}).get("seed_max_timeline", 0))
    if hot_seed_max <= 0:
        hot_seed_max = int(expected_after.get(hot_probe_video, {}).get("target_max_timeline", 0))
    kv_from = max(0, hot_seed_max - 1000)
    kv_to = max(kv_from + 1, hot_seed_max + 1)
    kv_payload = {
        "token": danmaku_token,
        "video_id": hot_probe_video,
        "from_ms": kv_from,
        "to_ms": kv_to,
        "limit": 1,
    }
    kv_resp = _post_json("/api/danmaku/list", kv_payload, timeout_sec=6.0)
    kv_code = int(kv_resp.get("code", -1))
    kv_rows = _extract_danmaku_rows(kv_resp) if kv_code == 0 else []
    kv_visible = 1 if (kv_code == 0 and len(kv_rows) > 0) else 0
    mysql_max_hot = int(last_stats.get(hot_probe_video, {}).get("max_timeline", 0))

    if kv_visible != 1:
        print(
            f"[DANMAKU_KV_VISIBILITY_FAIL] hot_video={hot_probe_video} "
            f"max_tl={hot_seed_max} mysql_max={mysql_max_hot} kv_visible=0 "
            f"code={kv_code} rows={len(kv_rows)} win=[{kv_from},{kv_to})"
        )
        raise RuntimeError(
            f"danmaku kv visibility fail video={hot_probe_video} code={kv_code} rows={len(kv_rows)}"
        )

    print(
        f"[DANMAKU_BARRIER_OK] hot_video={hot_probe_video} "
        f"max_tl={hot_seed_max} mysql_max={mysql_max_hot} kv_visible=1"
    )

    anchor_mode = str(
        os.environ.get("DANMAKU_ANCHOR_MODE", danmaku_cfg.get("anchor_mode", ""))
    ).strip() or "none"
    if anchor_mode == "fixed_seed_max":
        window_ms = int(danmaku_cfg.get("window_ms", 600000) or 600000)
        window_ms = max(1, window_ms)
        anchor_to = hot_seed_max
        anchor_from = max(0, anchor_to - window_ms)
        danmaku_cfg["from_ms"] = int(anchor_from)
        danmaku_cfg["to_ms"] = int(anchor_to)
        danmaku_cfg["window_mode"] = "fixed"
        cfg["danmaku"] = danmaku_cfg
        seed_report["read_window_from_ms"] = int(anchor_from)
        seed_report["read_window_to_ms"] = int(anchor_to)
        seed_report["read_anchor_video"] = hot_probe_video
        seed_report_path.write_text(json.dumps(seed_report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(
            f"[DANMAKU_ANCHOR_FIXED] video={hot_probe_video} "
            f"window=[{anchor_from},{anchor_to}) window_ms={window_ms}"
        )

    sample = selected.copy()
    random.Random(20260302).shuffle(sample)
    sample = sample[:min(smoke_k, len(sample))]
    vd_stats = query_video_danmaku_stats(sample, from_ms=from_ms, to_ms=to_ms)
    smoke_checks = []
    smoke_fail = []
    for v in sample:
        payload = {
            "token": danmaku_token,
            "video_id": v,
            "from_ms": from_ms,
            "to_ms": to_ms,
            "limit": smoke_limit,
        }
        resp = _post_json("/api/danmaku/list", payload, timeout_sec=6.0)
        code = int(resp.get("code", -1))
        rows = _extract_danmaku_rows(resp) if code == 0 else []
        allow_kv, kv_hit, read_path = _extract_danmaku_flags(resp)
        list_max = 0
        for it in rows:
            if isinstance(it, dict):
                try:
                    list_max = max(list_max, int(it.get("timeline_ms", 0)))
                except Exception:
                    pass
        mysql_count = int(vd_stats.get(v, {}).get("count", 0))
        mysql_max = int(vd_stats.get(v, {}).get("max_timeline", 0))
        ok = (code == 0) and (len(rows) <= max(smoke_limit, mysql_count)) and (list_max <= mysql_max or mysql_max == 0)
        row = {
            "video_id": v,
            "code": code,
            "list_count": len(rows),
            "list_max_timeline": list_max,
            "mysql_count": mysql_count,
            "mysql_max_timeline": mysql_max,
            "allow_kv": bool(allow_kv),
            "kv_hit": bool(kv_hit),
            "read_path": read_path,
            "ok": bool(ok),
        }
        smoke_checks.append(row)
        if not ok:
            smoke_fail.append(row)

    smoke_report = {
        "workload": workload_name,
        "scenario": scenario,
        "profile": profile,
        "sample_k": len(sample),
        "smoke_limit": smoke_limit,
        "strict": bool(smoke_strict),
        "checks": smoke_checks,
        "failures": smoke_fail,
    }
    smoke_report_path = profile_dir / "smoke_check_report_danmaku.json"
    smoke_report_path.write_text(json.dumps(smoke_report, ensure_ascii=False, indent=2), encoding="utf-8")
    if smoke_fail and smoke_strict:
        raise RuntimeError(f"danmaku smoke failed profile={profile} report={smoke_report_path}")

    return cfg


def restart_stack():
    run([str(root / "scripts" / "stop_all.sh")], check=False)
    run([str(root / "scripts" / "start_all.sh")], check=True)
    time.sleep(3)


def _post_json(path: str, payload: dict, timeout_sec: float = 5.0):
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url=f"http://{logic_host}:{logic_port}{path}",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            raw = resp.read().decode("utf-8", errors="ignore")
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="ignore")
    return json.loads(raw)


def _extract_data_obj(resp: dict):
    data = resp.get("data")
    if isinstance(data, dict):
        return data
    if isinstance(data, str):
        try:
            obj = json.loads(data)
            if isinstance(obj, dict):
                return obj
        except Exception:
            return {}
    return {}


def ensure_history_token():
    user_token = os.environ.get("HISTORY_TOKEN", "").strip()
    if user_token:
        return user_token

    seed_prefix = os.environ.get("HISTORY_SEED_ACCOUNT_PREFIX", "kvcache_bench_user")
    seed_password = os.environ.get("HISTORY_SEED_PASSWORD", "123456")
    acc = f"{seed_prefix}_{int(time.time())}"

    try:
        _post_json(
            "/api/register",
            {"account": acc, "password": seed_password, "name": acc},
            timeout_sec=6.0,
        )
    except Exception:
        pass

    login_resp = _post_json(
        "/api/login",
        {"account": acc, "password": seed_password},
        timeout_sec=6.0,
    )
    if login_resp.get("code") != 0:
        raise RuntimeError(f"seed login failed: {login_resp}")

    token = _extract_data_obj(login_resp).get("token", "")
    if not token:
        raise RuntimeError(f"seed login token missing: {login_resp}")

    print(f"[INFO] auto injected history token, len={len(token)} account={acc}")
    return token


def as_bool(v, default=False):
    if isinstance(v, bool):
        return v
    if v is None:
        return default
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "on"):
        return True
    if s in ("0", "false", "no", "off"):
        return False
    return default


def normalize_video_buckets(danmaku_cfg: dict):
    hot = list(danmaku_cfg.get("hot_videos", danmaku_cfg.get("hot_video_ids", [])) or [])
    cold = list(danmaku_cfg.get("cold_videos", danmaku_cfg.get("cold_video_ids", [])) or [])
    return hot, cold


def precheck_danmaku(cfg: dict, profile_dir: Path):
    danmaku_cfg = cfg.get("danmaku") or {}
    if not danmaku_cfg.get("enabled", False):
        return ""

    hot, cold = normalize_video_buckets(danmaku_cfg)
    if not hot and not cold:
        raise RuntimeError("danmaku enabled but hot_videos/cold_videos empty")

    hot_gate_on = as_bool(danmaku_cfg.get("hot_gate_on", False), False)
    if hot_gate_on and (not hot or not cold):
        raise RuntimeError("danmaku hot_gate_on=true requires both hot_videos and cold_videos")

    token = str(
        danmaku_cfg.get("token", "")
        or os.environ.get("DANMAKU_TOKEN", "")
        or os.environ.get("HISTORY_TOKEN", "")
    ).strip()
    if not token:
        token = ensure_history_token().strip()
    if not token:
        raise RuntimeError("danmaku precheck token empty")

    probe_video = hot[0] if hot else cold[0]
    probe_from = int(danmaku_cfg.get("from_ms", 0))
    probe_to = int(danmaku_cfg.get("to_ms", 0))
    probe_limit = max(1, int(danmaku_cfg.get("limit", 1)))

    resp = _post_json(
        "/api/danmaku/list",
        {
            "token": token,
            "video_id": probe_video,
            "from_ms": probe_from,
            "to_ms": probe_to,
            "limit": probe_limit,
        },
        timeout_sec=6.0,
    )
    if resp.get("code") != 0:
        raise RuntimeError(f"danmaku precheck failed: {resp}")

    report = profile_dir / "danmaku_precheck.txt"
    report.write_text(
        "\n".join([
            f"hot_count={len(hot)}",
            f"cold_count={len(cold)}",
            f"hot_gate_on={1 if hot_gate_on else 0}",
            f"probe_video={probe_video}",
            f"probe_code={resp.get('code', -1)}",
            f"token_len={len(token)}",
        ]) + "\n",
        encoding="utf-8",
    )
    print(
        f"[INFO] danmaku precheck ok hot={len(hot)} cold={len(cold)} "
        f"hot_gate_on={1 if hot_gate_on else 0} report={report}"
    )
    return token


def weighted_pick(rng: random.Random, hot, cold, hot_weight, cold_weight, idx):
    if not hot and not cold:
        return f"auto_{idx:03d}"
    if not hot:
        return cold[idx % len(cold)]
    if not cold:
        return hot[idx % len(hot)]
    total = max(1, hot_weight + cold_weight)
    x = rng.randint(1, total)
    if x <= hot_weight:
        return hot[idx % len(hot)]
    return cold[idx % len(cold)]


def build_workers(cfg, rng, kind, history_token_override="", sid_last_seq_map=None):
    if not cfg or not cfg.get("enabled", False):
        return []

    workers = []
    if kind == "history":
        proc_count = max(1, int(cfg.get("proc_count", 1)))
        io_threads = max(1, int(cfg.get("per_proc_io_threads", 1)))
        total_requests = max(1, int(cfg.get("total_requests", proc_count * io_threads)))
        mpc = max(1, math.ceil(total_requests / float(proc_count * io_threads)))

        sid_last_seq_map = sid_last_seq_map or {}
        hot = cfg.get("hot_sids", [])
        cold = cfg.get("cold_sids", [])
        hot_w = int(cfg.get("hot_weight", 80))
        cold_w = int(cfg.get("cold_weight", 20))
        for i in range(proc_count):
            sid = weighted_pick(rng, hot, cold, hot_w, cold_w, i)
            workers.append({
                "kind": "history",
                "name": f"history_p{i+1}",
                "session_id": sid,
                "io_threads": io_threads,
                "messages_per_conn": mpc,
                "interval_ms": int(cfg.get("interval_ms", 1)),
                "limit": int(cfg.get("limit", 20)),
                "pages": int(cfg.get("pages", 1)),
                "anchor_mode": cfg.get("anchor_mode", "seq"),
                "anchor_seq": int(cfg.get("anchor_seq", 0)),
                "anchor_ts_ms": int(cfg.get("anchor_ts_ms", 0)),
                "anchor_seq_exclusive": int(cfg.get("anchor_seq_exclusive", 0)),
                "token": cfg.get("token", "") or os.environ.get("HISTORY_TOKEN", "") or history_token_override,
                "latency_sample_rate": int(cfg.get("latency_sample_rate", 10)),
            })
            if workers[-1]["anchor_mode"] == "seq" and workers[-1]["anchor_seq"] <= 0:
                last_seq = int(sid_last_seq_map.get(sid, 0))
                if last_seq > 0:
                    workers[-1]["anchor_seq"] = last_seq + 1
    elif kind == "danmaku":
        hot, cold = normalize_video_buckets(cfg)
        if not hot and not cold:
            return []

        hot_w = int(cfg.get("hot_weight", 80))
        cold_w = int(cfg.get("cold_weight", 20))
        interval_ms = max(1, int(cfg.get("interval_ms", 1)))
        io_threads_total = int(cfg.get("io_threads_total", 0))
        proc_count_cfg = int(cfg.get("proc_count", 0))
        if io_threads_total <= 0:
            if proc_count_cfg > 0:
                io_threads_total = proc_count_cfg * max(1, int(cfg.get("per_proc_io_threads", 1)))
            else:
                io_threads_total = max(1, int(cfg.get("per_proc_io_threads", 1)))

        proc_count = proc_count_cfg if proc_count_cfg > 0 else min(4, io_threads_total)
        proc_count = max(1, min(proc_count, io_threads_total))
        per_proc_io = max(1, math.ceil(io_threads_total / float(proc_count)))

        duration_sec = int(cfg.get("duration_sec", 0))
        total_requests = int(cfg.get("total_requests", 0))
        if total_requests <= 0 and duration_sec > 0:
            req_per_thread = max(1, int((duration_sec * 1000) / interval_ms))
            total_requests = req_per_thread * io_threads_total
        if total_requests <= 0:
            total_requests = io_threads_total * max(1000, int(cfg.get("requests_per_thread", 2000)))

        mpc = max(1, math.ceil(total_requests / float(proc_count * per_proc_io)))
        hot_gate_on = as_bool(cfg.get("hot_gate_on", False), False)

        default_vid = (hot[0] if hot else cold[0])
        hot_flag = int(cfg.get("hot_flag", -1))
        if hot_gate_on and hot and cold:
            hot_flag = -1

        danmaku_token = str(
            cfg.get("token", "")
            or os.environ.get("DANMAKU_TOKEN", "")
            or os.environ.get("HISTORY_TOKEN", "")
        ).strip()

        for i in range(proc_count):
            workers.append({
                "kind": "danmaku",
                "name": f"danmaku_p{i+1}",
                "video_id": default_vid,
                "hot_video_ids": hot,
                "cold_video_ids": cold,
                "hot_weight": hot_w,
                "cold_weight": cold_w,
                "token": danmaku_token,
                "io_threads": per_proc_io,
                "messages_per_conn": mpc,
                "interval_ms": interval_ms,
                "from_ms": int(cfg.get("from_ms", 0)),
                "to_ms": int(cfg.get("to_ms", 0)),
                "limit": int(cfg.get("limit", 200)),
                "window_mode": cfg.get("window_mode", "fixed"),
                "window_ms": int(cfg.get("window_ms", 0)),
                "hot_flag": hot_flag,
                "latency_sample_rate": int(cfg.get("latency_sample_rate", 10)),
            })
    else:
        raise ValueError(kind)

    return workers


def build_load_cmd(w):
    base = [
        str(root / "build" / "load_test" / "load_tester"),
        "--logic-host", logic_host,
        "--logic-port", str(logic_port),
        "--connections", "1",
        "--io-threads", str(w["io_threads"]),
        "--messages-per-conn", str(w["messages_per_conn"]),
        "--interval-ms", str(w["interval_ms"]),
        "--latency-sample-rate", str(w["latency_sample_rate"]),
        "--debug-print-body", "0",
    ]
    if w["kind"] == "history":
        cmd = base + [
            "--mode", "http_history",
            "--history-session-id", w["session_id"],
            "--history-limit", str(w["limit"]),
            "--history-pages", str(w["pages"]),
            "--history-anchor-mode", w["anchor_mode"],
        ]
        if w.get("token"):
            cmd += ["--history-token", w["token"]]
        if w["anchor_mode"] == "time":
            cmd += [
                "--history-anchor-ts-ms", str(w["anchor_ts_ms"]),
                "--history-anchor-seq-exclusive", str(w["anchor_seq_exclusive"]),
            ]
        else:
            cmd += ["--history-anchor", str(w.get("anchor_seq", 0))]
        return cmd

    cmd = base + [
        "--mode", "http_danmaku_list",
        "--danmaku-video-id", w["video_id"],
        "--danmaku-from-ms", str(w["from_ms"]),
        "--danmaku-to-ms", str(w["to_ms"]),
        "--danmaku-limit", str(w["limit"]),
        "--danmaku-window-mode", w["window_mode"],
        "--danmaku-window-ms", str(w["window_ms"]),
        "--danmaku-hot", str(w["hot_flag"]),
    ]
    if w.get("token"):
        cmd += ["--danmaku-token", w["token"]]
    if w.get("hot_video_ids"):
        cmd += ["--danmaku-hot-video-ids", ",".join(w["hot_video_ids"])]
    if w.get("cold_video_ids"):
        cmd += ["--danmaku-cold-video-ids", ",".join(w["cold_video_ids"])]
    cmd += [
        "--danmaku-hot-weight", str(w.get("hot_weight", 80)),
        "--danmaku-cold-weight", str(w.get("cold_weight", 20)),
    ]
    return cmd


def write_meta(path: Path, payload: dict):
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def emit_round_key_lines(summary_csv: Path):
    if VERBOSE_LEVEL == "quiet" or not summary_csv.exists():
        return
    rows = []
    with summary_csv.open("r", encoding="utf-8", newline="") as fp:
        import csv
        rows = list(csv.DictReader(fp))

    for r in rows:
        workload = str(r.get("workload", ""))
        profile = str(r.get("profile", ""))
        scenario = str(r.get("场景", ""))
        print(
            f"[OK] summary.csv={summary_csv} scenario={scenario} profile={profile} workload={workload} "
            f"kv_hit_rate={r.get('kv_hit_rate', '')} ok_qps={r.get('ok_qps', '')} "
            f"p95={r.get('p95', '')} p99={r.get('p99', '')} mysql_queries_ps={r.get('mysql_queries_ps', '')}"
        )


try:
    stage("PRECHECK")
    stage_seen = set()
    for wf in workload_files:
        cfg = json.loads(Path(wf).read_text(encoding="utf-8"))
        workload_name = cfg.get("name", wf.stem)
        scenario = cfg.get("scenario", "unknown")

        if (not run_profiles_internal_call) and str(scenario).strip() == "danmaku_hotspot":
            raise RuntimeError(
                "run_profiles 已与 run_danmaku_hotspot 功能分离："
                f"workload={workload_name} scenario=danmaku_hotspot 请使用 scripts/bench/run_danmaku_hotspot.sh"
            )

        for profile in profiles:
            cfg_run = json.loads(json.dumps(cfg, ensure_ascii=False))
            if profile not in stage_seen:
                stage(f"RUN {profile}")
                stage_seen.add(profile)
            print(f"[RUN] scenario={scenario} profile={profile} workload={workload_name}")
            profile_dir = out_root / workload_name / profile
            load_dir = profile_dir / "load"
            profile_dir.mkdir(parents=True, exist_ok=True)
            load_dir.mkdir(parents=True, exist_ok=True)

            apply_profile(profile)
            if is_full_cycle_workload(cfg_run, workload_name, scenario):
                set_conf(logic_conf, "enable_kv_chat_read_time_index", "false")
            restart_stack()
            reset_runtime_logs()

            before_path = profile_dir / "mysql_before.log"
            after_path = profile_dir / "mysql_after.log"
            state_path = profile_dir / "inject_state.env"

            run([str(root / "scripts" / "bench" / "collect_mysql.sh"), "snapshot", "--label", "before", "--out", str(before_path)], check=True)

            inject = cfg_run.get("inject", {}) or {}
            inject_type = inject.get("type", "none")
            inject_value = str(inject.get("value", ""))
            injected = False

            history_cfg = cfg_run.get("history") or {}
            history_enabled = bool(history_cfg.get("enabled", False))
            history_token_override = ""
            sid_last_seq_seed = {}
            if history_enabled:
                if is_full_cycle_workload(cfg_run, workload_name, scenario):
                    cfg_run, sid_last_seq_seed = run_full_cycle_seed_barrier_smoke(
                        cfg_run,
                        workload_name,
                        scenario,
                        profile,
                        profile_dir,
                    )
                else:
                    cfg_run, sid_last_seq_seed = maybe_resolve_hotspot_sessions(cfg_run, scenario, workload_name)

                history_cfg = cfg_run.get("history") or {}
                configured_token = str(history_cfg.get("token", "") or "").strip()
                env_token = os.environ.get("HISTORY_TOKEN", "").strip()
                if not configured_token and not env_token:
                    history_token_override = ensure_history_token()
                sid_last_seq_map = precheck_history_sessions(cfg_run, sid_last_seq_seed, profile_dir)
            else:
                sid_last_seq_map = {}

            danmaku_token = precheck_danmaku(cfg_run, profile_dir)
            if danmaku_token:
                os.environ["DANMAKU_TOKEN"] = danmaku_token
                danmaku_cfg = cfg_run.get("danmaku") or {}
                if danmaku_cfg.get("enabled", False):
                    danmaku_cfg["token"] = danmaku_token
                    cfg_run["danmaku"] = danmaku_cfg
            if danmaku_token and is_danmaku_full_cycle_workload(cfg_run, workload_name, scenario):
                cfg_run = run_danmaku_seed_barrier_smoke(
                    cfg_run,
                    workload_name,
                    scenario,
                    profile,
                    profile_dir,
                    danmaku_token,
                )

            rng = random.Random(20260302)
            history_workers = build_workers(cfg_run.get("history"), rng, "history", history_token_override, sid_last_seq_map)
            danmaku_workers = build_workers(cfg_run.get("danmaku"), rng, "danmaku")
            workers = history_workers + danmaku_workers

            if not workers:
                print(f"[WARN] no enabled workers for workload={workload_name}, skip")
                continue

            start = time.time()
            procs = []
            try:
                if inject_type != "none":
                    run([
                        str(root / "scripts" / "bench" / "apply_inject.sh"),
                        "--type", inject_type,
                        "--value", inject_value,
                        "--state-file", str(state_path),
                    ], check=True)
                    injected = True

                for w in workers:
                    cmd = build_load_cmd(w)
                    log_path = load_dir / f"{w['name']}.log"
                    with open(log_path, "w", encoding="utf-8") as f:
                        f.write("# " + " ".join(cmd) + "\n")
                    fp = open(log_path, "a", encoding="utf-8")
                    p = subprocess.Popen(cmd, cwd=str(root), stdout=fp, stderr=subprocess.STDOUT)
                    procs.append((p, fp, str(log_path)))

                for p, fp, lp in procs:
                    rc = p.wait()
                    fp.flush()
                    fp.close()
                    if rc != 0:
                        print(f"[WARN] load worker exit code={rc}, log={lp}")
            finally:
                if injected:
                    run([
                        str(root / "scripts" / "bench" / "revert_inject.sh"),
                        "--state-file", str(state_path),
                    ], check=False)

            end = time.time()
            wall_sec = max(0.001, end - start)

            run([str(root / "scripts" / "bench" / "collect_mysql.sh"), "snapshot", "--label", "after", "--out", str(after_path)], check=True)

            collect_runtime_logs(profile_dir)

            write_meta(profile_dir / "meta.json", {
                "workload": workload_name,
                "scenario": scenario,
                "profile": profile,
                "wall_sec": wall_sec,
                "worker_count": len(workers),
                "history_worker_count": len(history_workers),
                "danmaku_worker_count": len(danmaku_workers),
                "workers": workers,
                "inject": inject,
                "logic_host": logic_host,
                "logic_port": logic_port,
                "danmaku_precheck_token_len": len(danmaku_token),
                "ts_epoch_start": int(start),
                "ts_epoch_end": int(end),
            })

    summary_csv = out_root / "summary.csv"
    stage("PARSE")
    run([
        str(root / "scripts" / "bench" / "parse_results.py"),
        "--run-dir", str(out_root),
        "--output-csv", str(summary_csv),
    ], check=True)
    emit_round_key_lines(summary_csv)

    stage("DONE")
    print(f"[DONE] run dir: {out_root}")
    print(f"[DONE] summary csv: {summary_csv}")
except Exception as exc:
    log_err(f"[FAIL] reason={exc} see={out_root}")
    raise
finally:
    logic_conf.write_text(orig_logic_conf_text, encoding="utf-8")
    job_conf.write_text(orig_job_conf_text, encoding="utf-8")
    print("[INFO] restored conf/logic.conf and conf/job.conf")
PY

SUMMARY_CSV="$OUT_ROOT/summary.csv"
COMBINED_CSV="$OUT_ROOT/summary_combined.csv"

if [[ -f "$SUMMARY_CSV" ]]; then
    python3 - "$SUMMARY_CSV" "$COMBINED_CSV" <<'PY'
import csv
import shutil
import sys
from pathlib import Path

src = Path(sys.argv[1])
dst = Path(sys.argv[2])
rows = []
with src.open("r", encoding="utf-8", newline="") as fp:
        rows = list(csv.DictReader(fp))
profiles = {str(r.get("profile", "")).strip() for r in rows}
if len(profiles) >= 2:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
PY

    if [[ -f "$COMBINED_CSV" ]]; then
        {
            echo "scenario=profiles"
            echo "timestamp=$(basename "$OUT_ROOT")"
            echo "combined_csv=$COMBINED_CSV"
        } > "$OUT_ROOT/summary_combined.txt"
    fi

    scale_line="requests=derived_from_workloads,concurrency=derived_from_workers,limit=by_workload"
    report_input_csv="$COMBINED_CSV"
    if [[ ! -f "$report_input_csv" ]]; then
        report_input_csv="$SUMMARY_CSV"
    fi
    generate_interview_report \
        "$OUT_ROOT/interview_report.md" \
        "profiles" \
        "$(basename "$OUT_ROOT")" \
        "$(printf '%s' "$*")" \
        "$scale_line" \
        "$report_input_csv" \
        "" \
        "$OUT_ROOT"

    if _bench_is_normal_or_debug; then
        print_key_metrics_line "$SUMMARY_CSV" "run_profiles"
    fi

    if artifact_is_demo; then
        {
            echo "timestamp=$(basename "$OUT_ROOT")"
            echo "mode=demo"
            echo
            echo "[logic.conf]"
            cat "$LOGIC_CONF"
            echo
            echo "[job.conf]"
            cat "$JOB_CONF"
        } > "$OUT_ROOT/config_snapshot.txt"

        python3 - "$OUT_ROOT" "$SUMMARY_CSV" <<'PY'
import csv
import sys
from pathlib import Path

out_root = Path(sys.argv[1])
summary_csv = Path(sys.argv[2])

rows = []
with summary_csv.open("r", encoding="utf-8", newline="") as fp:
    rows = list(csv.DictReader(fp))

root_keep = {
    out_root / "summary.csv",
    out_root / "summary_combined.csv",
    out_root / "summary_combined.txt",
    out_root / "interview_report.md",
    out_root / "config_snapshot.txt",
}

profile_keep = set()
for r in rows:
    workload = (r.get("workload") or "").strip()
    profile = (r.get("profile") or "").strip()
    if not workload or not profile:
        continue
    pdir = out_root / workload / profile
    pdir.mkdir(parents=True, exist_ok=True)
    p_csv = pdir / "summary.csv"
    cols = list(r.keys())
    with p_csv.open("w", encoding="utf-8", newline="") as fp:
        w = csv.DictWriter(fp, fieldnames=cols)
        w.writeheader()
        w.writerow(r)
    p_txt = pdir / "summary.txt"
    p_txt.write_text(
        "\n".join([
            f"workload={workload}",
            f"profile={profile}",
            f"scenario={r.get('场景','')}",
            f"kv_hit_rate={r.get('kv_hit_rate','')}",
            f"fallback_rate={r.get('fallback_rate','')}",
            f"ok_qps={r.get('ok_qps','')}",
            f"p95={r.get('p95','')}",
            f"p99={r.get('p99','')}",
            f"mysql_queries_ps={r.get('mysql_queries_ps','')}",
        ]) + "\n",
        encoding="utf-8",
    )
    profile_keep.add(p_csv)
    profile_keep.add(p_txt)

for path in sorted(out_root.rglob("*"), reverse=True):
    if path.is_file():
        if path in root_keep or path in profile_keep:
            continue
        path.unlink(missing_ok=True)
    elif path.is_dir():
        if path == out_root:
            continue
        try:
            next(path.iterdir())
        except StopIteration:
            path.rmdir()
PY
  fi
fi
