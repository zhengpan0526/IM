#!/bin/bash
check_port() { netstat -tlnp 2>/dev/null | grep -q ":$2 " && echo "[OK] $1 ($2)" || echo "[NO] $1 ($2)"; }
check_proc() { pgrep -f "$2" >/dev/null 2>&1 && echo "[OK] $1" || echo "[NO] $1"; }
echo "=== Spark Push Status ==="
check_port "Zookeeper" 2181; check_port "Kafka" 9092; check_port "MySQL" 3306; check_port "Redis" 6379
check_port "Logic HTTP" 9101; check_port "Logic gRPC" 9100; check_port "Comet WS" 9200; check_port "Comet gRPC" 9205; check_port "Web Demo" 9080
check_proc "Job Server" "(job_server|jobserver)"
ps -eo pid,ppid,pgid,cmd | grep -E 'logic(_)?server|comet(_)?server|job(_)?server|web_demo_server|webdemoserver' | grep -v grep
