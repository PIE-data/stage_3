#!/usr/bin/env bash
# Starts N workers on this node using an explicit Bash configuration.
#   scripts/run-local.sh [config file] [worker-1 ...]  default: all workers
# Needs: worker/target/worker.jar (mvn -q package -DskipTests), Java 17+, curl.
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG_PATH="${1:-$PROJECT_ROOT/deploy/local/local.env}"
if (($#)); then shift; fi
selected=("$@")
[[ -f "$CONFIG_PATH" ]] || { echo "configuration file not found: $CONFIG_PATH" >&2; exit 1; }
# shellcheck source=/dev/null
source "$CONFIG_PATH"
SERVER_BIND="${SERVER_BIND:-127.0.0.1}"
ADVERTISE_HOST="${ADVERTISE_HOST:-127.0.0.1}"
HZ_INTERFACE="${HZ_INTERFACE:-$ADVERTISE_HOST}"
HZ_MEMBERS="${HZ_MEMBERS:-127.0.0.1}"
CORPUS_DIR="${CORPUS_DIR:-$PROJECT_ROOT/spec/corpus}"
CONSUL_AGENT_URL="${CONSUL_AGENT_URL:-}"

JAR="$PROJECT_ROOT/worker/target/worker.jar"
[[ -f "$JAR" ]] || { echo "missing $JAR: run 'mvn -q package -DskipTests' first" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is required" >&2; exit 1; }

mkdir -p "$RUN_DIR/logs" "$RUN_DIR/pids"
count=${#WORKER_ROLES_LIST[@]}
if ((${#selected[@]} == 0)); then
    for ((i = 1; i <= count; i++)); do selected+=("worker-$i"); done
fi
for worker in "${selected[@]}"; do
    if [[ ! "$worker" =~ ^worker-([1-9][0-9]*)$ ]] || ((10#${BASH_REMATCH[1]} > count)); then
        echo "invalid worker: $worker" >&2; exit 1
    fi
done
for ((i = 0; i < ${#selected[@]}; i++)); do
    for ((j = i + 1; j < ${#selected[@]}; j++)); do
        [[ "${selected[i]}" != "${selected[j]}" ]] || { echo "duplicate worker: ${selected[i]}" >&2; exit 1; }
    done
done
for worker in "${selected[@]}"; do
    f="$RUN_DIR/pids/$worker.pid"
    if [[ -f "$f" ]]; then
        if kill -0 "$(cat "$f")" 2>/dev/null; then
            echo "$worker already running (see $f)" >&2
            exit 1
        fi
        rm -f "$f"
    fi
done

# Host only, no port: Hazelcast tries HZ_PORT .. HZ_PORT + HZ_PORT_COUNT - 1 on it
# (port ranges such as 127.0.0.1:5701-5720 are not accepted in the member list).
members="$HZ_MEMBERS"

for worker in "${selected[@]}"; do
    i="${worker#worker-}"
    roles="${WORKER_ROLES_LIST[$((i - 1))]}"
    port=$((HTTP_BASE_PORT + (i - 1) * PORT_STEP))
    log="$RUN_DIR/logs/worker-$i.log"
    mkdir -p "$RUN_DIR/data/worker-$i"
    WORKER_ROLES="$roles" \
    NODE_ID="$NODE_ID" \
    DESIGN="$DESIGN" \
    SERVER_PORT="$port" \
    SERVER_BIND="$SERVER_BIND" \
    ADVERTISE_HOST="$ADVERTISE_HOST" \
    HZ_INTERFACE="$HZ_INTERFACE" \
    HZ_CLUSTER_NAME="$HZ_CLUSTER_NAME" \
    HZ_PORT="$HZ_PORT" \
    HZ_PORT_COUNT="$HZ_PORT_COUNT" \
    HZ_MEMBERS="$members" \
    DATA_DIR="$RUN_DIR/data/worker-$i" \
    CORPUS_DIR="$CORPUS_DIR" \
    CONSUL_AGENT_URL="$CONSUL_AGENT_URL" \
        nohup "$JAVA_BIN" "-Xmx$JAVA_HEAP_MAX" -jar "$JAR" >"$log" 2>&1 &
    echo $! >"$RUN_DIR/pids/worker-$i.pid"
    echo "worker-$i  pid $!  http $ADVERTISE_HOST:$port  roles $roles  log $log"
done
if [[ "${WAIT_FOR_READY:-1}" == 0 ]]; then
    echo "workers started; wait for all cluster nodes, then run scripts/check-cluster.sh"
    exit 0
fi

echo "waiting for /health/ready (timeout ${STARTUP_TIMEOUT_SECONDS}s)..."
deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))
for worker in "${selected[@]}"; do
    i="${worker#worker-}"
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
echo "all ${#selected[@]} selected workers ready"
"$PROJECT_ROOT/scripts/status-local.sh" "$CONFIG_PATH"
