#!/bin/bash
# Spark Push 一键停止脚本
# 更新日期: 2026-02-05

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

KAFKA_HOME="$HOME/3rd/kafka_2.13-3.7.0"

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }

service_pids() {
    local pattern="$1"
    pgrep -f "$pattern" 2>/dev/null || true
}

is_running() {
    local pattern="$1"
    pgrep -f "$pattern" >/dev/null 2>&1
}

stop_service() {
    local name="$1"
    local pattern="$2"
    local timeout="${3:-8}"

    log_info "停止 ${name}..."

    local pids
    pids="$(service_pids "$pattern")"
    if [ -z "$pids" ]; then
        log_info "${name} 未运行"
        return 0
    fi

    kill -TERM $pids 2>/dev/null || true

    local waited=0
    while is_running "$pattern" && [ "$waited" -lt "$timeout" ]; do
        sleep 1
        waited=$((waited + 1))
    done

    if is_running "$pattern"; then
        log_info "${name} 仍在运行，执行强制停止(SIGKILL)..."
        pids="$(service_pids "$pattern")"
        [ -n "$pids" ] && kill -KILL $pids 2>/dev/null || true
        sleep 1
    fi

    if is_running "$pattern"; then
        echo -e "${RED}[ERROR]${NC} ${name} 停止失败，请手动检查"
        return 1
    fi

    log_info "${name} 已停止"
    return 0
}

# 停止应用服务
stop_service "Web Demo" "(web_demo_server|webdemoserver)"
stop_service "Job Server" "(job_server|jobserver)"
stop_service "Comet Server" "(comet_server|cometserver)"
stop_service "Logic Server" "(logic_server|logicserver)"

# 可选：停止Kafka和Zookeeper（默认不停止）
if [ "$1" == "--all" ]; then
    log_info "停止 Kafka..."
    "$KAFKA_HOME/bin/kafka-server-stop.sh" 2>/dev/null || true
    sleep 3
    
    log_info "停止 Zookeeper..."
    "$KAFKA_HOME/bin/zookeeper-server-stop.sh" 2>/dev/null || true
fi

sleep 1
echo ""
log_info "服务已停止"
echo ""
echo "提示: 使用 --all 参数可同时停止 Kafka 和 Zookeeper"
