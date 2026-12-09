#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TEMPLATE_PATH="$PROJECT_ROOT/deploy/mirror/nginx.conf.template"

MIRROR_RUNTIME_DIR="${MIRROR_RUNTIME_DIR:-$HOME/s3-mirror}"
MIRROR_ROOT="${MIRROR_ROOT:-$HOME/bench/stage_1/infra/mirror}"
MIRROR_BIND="${MIRROR_BIND:-0.0.0.0}"
MIRROR_PORT="${MIRROR_PORT:-8081}"
NGINX_BIN="${NGINX_BIN:-nginx}"

RENDERED_CONF="$MIRROR_RUNTIME_DIR/nginx.conf"
PID_FILE="$MIRROR_RUNTIME_DIR/nginx.pid"
ACCESS_LOG="$MIRROR_RUNTIME_DIR/logs/access.jsonl"
ERROR_LOG="$MIRROR_RUNTIME_DIR/logs/error.log"

fail() {
    echo "mirror error: $*" >&2
    exit 1
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

validate_port() {
    [[ "$MIRROR_PORT" =~ ^[0-9]+$ ]] || fail "MIRROR_PORT must be an integer, got '$MIRROR_PORT'"
    ((MIRROR_PORT >= 1 && MIRROR_PORT <= 65535)) || fail "MIRROR_PORT out of range: $MIRROR_PORT"
}

is_running() {
    [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null
}

health_url() {
    local check_host="$MIRROR_BIND"
    if [[ "$check_host" == "0.0.0.0" ]]; then
        check_host="127.0.0.1"
    fi
    echo "http://${check_host}:${MIRROR_PORT}/health"
}

render_config() {
    local resolved_root
    [[ -d "$MIRROR_ROOT" ]] || fail "MIRROR_ROOT directory does not exist: $MIRROR_ROOT"
    resolved_root="$(cd "$MIRROR_ROOT" && pwd)"
    [[ -f "$TEMPLATE_PATH" ]] || fail "missing nginx template: $TEMPLATE_PATH"

    mkdir -p \
        "$MIRROR_RUNTIME_DIR/logs" \
        "$MIRROR_RUNTIME_DIR/client_temp" \
        "$MIRROR_RUNTIME_DIR/proxy_temp" \
        "$MIRROR_RUNTIME_DIR/fastcgi_temp" \
        "$MIRROR_RUNTIME_DIR/uwsgi_temp" \
        "$MIRROR_RUNTIME_DIR/scgi_temp"

    local escaped_root="${resolved_root//&/\\&}"
    escaped_root="${escaped_root//|/\\|}"

    sed \
        -e "s|__MIRROR_BIND__|$MIRROR_BIND|g" \
        -e "s|__MIRROR_PORT__|$MIRROR_PORT|g" \
        -e "s|__MIRROR_ROOT__|$escaped_root|g" \
        "$TEMPLATE_PATH" >"$RENDERED_CONF"
}

start_mirror() {
    require_command "$NGINX_BIN"
    require_command curl
    validate_port

    if is_running; then
        fail "corpus mirror is already running (pid $(cat "$PID_FILE"))"
    fi
    rm -f "$PID_FILE"

    render_config
    "$NGINX_BIN" -t -p "$MIRROR_RUNTIME_DIR/" -e logs/error.log -c "$RENDERED_CONF" >/dev/null
    "$NGINX_BIN" -p "$MIRROR_RUNTIME_DIR/" -e logs/error.log -c "$RENDERED_CONF"

    local url
    url="$(health_url)"
    for _ in $(seq 1 30); do
        if curl -fsS "$url" >/dev/null 2>&1; then
            echo "corpus mirror ready at http://${MIRROR_BIND}:${MIRROR_PORT} (root: $MIRROR_ROOT)"
            return 0
        fi
        sleep 0.1
    done
    fail "corpus mirror did not become healthy at $url (check $ERROR_LOG)"
}

stop_mirror() {
    if ! is_running; then
        rm -f "$PID_FILE"
        echo "corpus mirror is not running"
        return 0
    fi
    local pid
    pid="$(cat "$PID_FILE")"
    if command -v "$NGINX_BIN" >/dev/null 2>&1 && [[ -f "$RENDERED_CONF" ]]; then
        "$NGINX_BIN" -p "$MIRROR_RUNTIME_DIR/" -e logs/error.log -c "$RENDERED_CONF" -s quit || kill "$pid" 2>/dev/null || true
    else
        kill "$pid" 2>/dev/null || true
    fi
    for _ in $(seq 1 30); do
        if ! kill -0 "$pid" 2>/dev/null; then
            rm -f "$PID_FILE"
            echo "corpus mirror stopped"
            return 0
        fi
        sleep 0.1
    done
    kill -9 "$pid" 2>/dev/null || true
    rm -f "$PID_FILE"
    echo "corpus mirror killed"
}

status_mirror() {
    if is_running; then
        echo "state: running (pid $(cat "$PID_FILE"))"
        echo "health: $(curl -fsS "$(health_url)" 2>/dev/null || echo "UNREACHABLE")"
    else
        echo "state: stopped"
    fi
    if [[ -f "$ACCESS_LOG" ]]; then
        python3 - "$ACCESS_LOG" <<'PY'
import json
import sys
from collections import Counter

log_path = sys.argv[1]
ok_uris = Counter()
status_counts = Counter()
with open(log_path, encoding="utf-8") as handle:
    for line in handle:
        line = line.strip()
        if not line:
            continue
        entry = json.loads(line)
        code = int(entry.get("status", 0))
        status_counts[code] += 1
        if code == 200:
            ok_uris[entry.get("uri", "")] += 1

duplicates = {uri: count for uri, count in ok_uris.items() if count > 1}
print(f"requests_by_status: {dict(sorted(status_counts.items()))}")
print(f"unique_200_books: {len(ok_uris)}")
print(f"duplicate_200_books: {len(duplicates)}")
PY
    fi
}

reset_logs() {
    mkdir -p "$MIRROR_RUNTIME_DIR/logs"
    : >"$ACCESS_LOG"
    if is_running; then
        kill -USR1 "$(cat "$PID_FILE")"
    fi
    echo "cleared $ACCESS_LOG"
}

seed_golden() {
    local target="${1:-$MIRROR_RUNTIME_DIR/golden-corpus}"
    local manifest="$PROJECT_ROOT/spec/golden/manifest_20.txt"
    [[ -f "$manifest" ]] || fail "missing golden manifest: $manifest"
    local count=0
    while IFS= read -r raw_line || [[ -n "$raw_line" ]]; do
        local id="${raw_line//[[:space:]]/}"
        [[ -z "$id" || "$id" == \#* ]] && continue
        local src="$PROJECT_ROOT/spec/golden/${id}.txt"
        [[ -f "$src" ]] || fail "missing golden book file: $src"
        mkdir -p "$target/cache/epub/$id"
        cp -f "$src" "$target/cache/epub/$id/pg${id}.txt"
        count=$((count + 1))
    done <"$manifest"
    echo "seeded $count golden books into $target"
}

verify_corpus() {
    local spec="${1:-1000}"
    local manifest="$spec"
    if [[ "$spec" =~ ^[0-9]+$ ]]; then
        manifest="$PROJECT_ROOT/spec/corpus/manifest_${spec}.txt"
    fi
    [[ -f "$manifest" ]] || fail "manifest not found: $manifest"
    [[ -d "$MIRROR_ROOT" ]] || fail "MIRROR_ROOT directory does not exist: $MIRROR_ROOT"

    local total=0
    local present=0
    local missing=0
    while IFS= read -r raw_line || [[ -n "$raw_line" ]]; do
        local id="${raw_line//[[:space:]]/}"
        [[ -z "$id" || "$id" == \#* ]] && continue
        total=$((total + 1))
        if [[ -f "$MIRROR_ROOT/cache/epub/$id/pg${id}.txt" || -f "$MIRROR_ROOT/${id}.txt" ]]; then
            present=$((present + 1))
        else
            missing=$((missing + 1))
        fi
    done <"$manifest"
    echo "manifest: $manifest"
    echo "mirror_root: $MIRROR_ROOT"
    echo "total: $total  present: $present  missing: $missing"
}

usage() {
    cat <<'EOF'
Usage: scripts/mirror.sh <start|stop|status|reset-logs|seed-golden [dir]|verify-corpus [tier|manifest]>

Environment variables:
  MIRROR_ROOT         Root directory with cache/epub/<id>/pg<id>.txt (Gutenberg layout) or <id>.txt
                      (flat Stage 1 mirror) (default: ~/bench/stage_1/infra/mirror)
  MIRROR_BIND         Address nginx binds to (default: 0.0.0.0)
  MIRROR_PORT         Port nginx listens on (default: 8081)
  MIRROR_RUNTIME_DIR  Runtime folder for pid, temp dirs and logs/access.jsonl (default: ~/s3-mirror)
EOF
}

case "${1:-}" in
    start) start_mirror ;;
    stop) stop_mirror ;;
    status) status_mirror ;;
    reset-logs) reset_logs ;;
    seed-golden) seed_golden "${2:-}" ;;
    verify-corpus) verify_corpus "${2:-1000}" ;;
    *) usage; exit 1 ;;
esac
