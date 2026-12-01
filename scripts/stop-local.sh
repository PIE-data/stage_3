#!/usr/bin/env bash
# Stops the local-mode workers started by run-local.sh (SIGTERM, then SIGKILL after the timeout).
#   scripts/stop-local.sh [config file]
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG_PATH="${1:-$PROJECT_ROOT/deploy/local/local.env}"
# shellcheck source=/dev/null
source "$CONFIG_PATH"

shopt -s nullglob
pids=("$RUN_DIR"/pids/*.pid)
if ((${#pids[@]} == 0)); then
    echo "no local workers recorded in $RUN_DIR/pids"
    exit 0
fi

for f in "${pids[@]}"; do
    pid="$(cat "$f")"
    if kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid"
        echo "sent SIGTERM to $(basename "$f" .pid) (pid $pid)"
    fi
done

deadline=$((SECONDS + STOP_TIMEOUT_SECONDS))
for f in "${pids[@]}"; do
    pid="$(cat "$f")"
    while kill -0 "$pid" 2>/dev/null; do
        if ((SECONDS >= deadline)); then
            kill -KILL "$pid" 2>/dev/null || true
            echo "$(basename "$f" .pid) did not stop in ${STOP_TIMEOUT_SECONDS}s: SIGKILL"
            break
        fi
        sleep 0.5
    done
    rm -f "$f"
done
echo "all local workers stopped (logs kept in $RUN_DIR/logs)"
