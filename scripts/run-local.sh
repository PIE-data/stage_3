#!/usr/bin/env bash
# Starts N workers on this machine forming one Hazelcast cluster (local mode, docs/NETWORK.md §1).
#   scripts/run-local.sh [config file]        default: deploy/local/local.env
# Needs: worker/target/worker.jar (mvn -q package -DskipTests), Java 17+, curl.
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG_PATH="${1:-$PROJECT_ROOT/deploy/local/local.env}"
[[ -f "$CONFIG_PATH" ]] || { echo "configuration file not found: $CONFIG_PATH" >&2; exit 1; }
# shellcheck source=/dev/null
source "$CONFIG_PATH"

JAR="$PROJECT_ROOT/worker/target/worker.jar"
[[ -f "$JAR" ]] || { echo "missing $JAR: run 'mvn -q package -DskipTests' first" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is required" >&2; exit 1; }

mkdir -p "$RUN_DIR/logs" "$RUN_DIR/pids"
if compgen -G "$RUN_DIR/pids/*.pid" >/dev/null; then
    for f in "$RUN_DIR"/pids/*.pid; do
        if kill -0 "$(cat "$f")" 2>/dev/null; then
            echo "workers already running (see $RUN_DIR/pids); run scripts/stop-local.sh first" >&2
            exit 1
        fi
        rm -f "$f"
    done
fi

count=${#WORKER_ROLES_LIST[@]}
# Host only, no port: Hazelcast tries HZ_PORT .. HZ_PORT + HZ_PORT_COUNT - 1 on it
# (port ranges such as 127.0.0.1:5701-5720 are not accepted in the member list).
members="127.0.0.1"

for ((i = 1; i <= count; i++)); do
    roles="${WORKER_ROLES_LIST[$((i - 1))]}"
    port=$((HTTP_BASE_PORT + (i - 1) * PORT_STEP))
    log="$RUN_DIR/logs/worker-$i.log"
    mkdir -p "$RUN_DIR/data/worker-$i"
    WORKER_ROLES="$roles" \
    NODE_ID="$NODE_ID" \
    DESIGN="$DESIGN" \
    SERVER_PORT="$port" \
    SERVER_BIND="127.0.0.1" \
    ADVERTISE_HOST="127.0.0.1" \
    HZ_CLUSTER_NAME="$HZ_CLUSTER_NAME" \
    HZ_PORT="$HZ_PORT" \
    HZ_PORT_COUNT="$HZ_PORT_COUNT" \
    HZ_MEMBERS="$members" \
    DATA_DIR="$RUN_DIR/data/worker-$i" \
    CORPUS_DIR="$PROJECT_ROOT/spec/corpus" \
        nohup "$JAVA_BIN" "-Xmx$JAVA_HEAP_MAX" -jar "$JAR" >"$log" 2>&1 &
    echo $! >"$RUN_DIR/pids/worker-$i.pid"
    echo "worker-$i  pid $!  http 127.0.0.1:$port  roles $roles  log $log"
done

echo "waiting for /health/ready (timeout ${STARTUP_TIMEOUT_SECONDS}s)..."
deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))
for ((i = 1; i <= count; i++)); do
    port=$((HTTP_BASE_PORT + (i - 1) * PORT_STEP))
    until curl -fsS "http://127.0.0.1:$port/health/ready" >/dev/null 2>&1; do
        if ! kill -0 "$(cat "$RUN_DIR/pids/worker-$i.pid")" 2>/dev/null; then
            echo "worker-$i exited; last log lines:" >&2
            tail -n 20 "$RUN_DIR/logs/worker-$i.log" >&2
            exit 1
        fi
        if ((SECONDS >= deadline)); then
            echo "worker-$i not ready after ${STARTUP_TIMEOUT_SECONDS}s; see $RUN_DIR/logs/worker-$i.log" >&2
            exit 1
        fi
        sleep 1
    done
done
echo "all $count workers ready"
"$PROJECT_ROOT/scripts/status-local.sh" "$CONFIG_PATH"
