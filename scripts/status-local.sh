#!/usr/bin/env bash
# One line per local-mode worker: readiness, roles, identity and the cluster it sees.
#   scripts/status-local.sh [config file]
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG_PATH="${1:-$PROJECT_ROOT/deploy/local/local.env}"
# shellcheck source=/dev/null
source "$CONFIG_PATH"

count=${#WORKER_ROLES_LIST[@]}
for ((i = 1; i <= count; i++)); do
    port=$((HTTP_BASE_PORT + (i - 1) * PORT_STEP))
    url="http://127.0.0.1:$port"
    ready="$(curl --connect-timeout 1 --max-time 2 -s -o /dev/null -w '%{http_code}' "$url/health/ready" || true)"
    status="$(curl --connect-timeout 1 --max-time 2 -fsS "$url/status" 2>/dev/null || true)"
    if [[ -z "$status" ]]; then
        echo "worker-$i  $url  DOWN"
        continue
    fi
    python3 - "$i" "$url" "$ready" "$status" <<'EOF'
import json, sys
i, url, ready, raw = sys.argv[1:5]
s = json.loads(raw)
c = s.get("cluster", {})
members = c.get("members", [])
print(f"worker-{i}  {url}  ready={ready}  node={s['node_id']}  worker={s['worker_id'][:8]}  "
      f"roles={s['roles']}  design={s['design']}  cluster={c.get('state')} members={len(members)} safe={c.get('safe')}")
EOF
done
