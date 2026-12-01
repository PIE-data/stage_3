#!/usr/bin/env bash
# Network spike check (docs/NETWORK.md section 3): asks each worker for /status and prints the
# cluster it sees, its readiness and its clock offset from this machine.
#   scripts/check-cluster.sh 192.168.1.10:7100 192.168.1.11:7100 [...]
# Exit code 0 only if every worker answers, is ready and sees the same members.
set -euo pipefail
(($# > 0)) || { echo "usage: $0 host:port [host:port ...]" >&2; exit 2; }

python3 - "$@" <<'EOF'
import json, sys, time, urllib.request

def get(url):
    t0 = time.time() * 1000
    with urllib.request.urlopen(url, timeout=5) as r:
        body = r.read().decode()
        code = r.status
    t1 = time.time() * 1000
    return code, body, t0, t1

ok = True
views = {}
for target in sys.argv[1:]:
    base = f"http://{target}"
    try:
        _, raw, t0, t1 = get(base + "/status")
        s = json.loads(raw)
    except Exception as e:
        print(f"{target:24} DOWN  ({e})")
        ok = False
        continue
    try:
        ready = get(base + "/health/ready")[0]
    except Exception:
        ready = 503
    offset = s.get("time_ms", 0) - (t0 + t1) / 2
    members = sorted(f"{m['node_id']}/{m['worker_id'][:8]}" for m in s["cluster"].get("members", []))
    views[target] = members
    print(f"{target:24} ready={ready} node={s['node_id']} worker={s['worker_id'][:8]} roles={s['roles']} "
          f"members={len(members)} safe={s['cluster'].get('safe')} clock_offset_ms={offset:+.0f} (rtt {t1 - t0:.0f} ms)")
    ok &= ready == 200
if len({tuple(v) for v in views.values()}) > 1:
    print("WARNING: workers see different member lists (split cluster?)")
    ok = False
for target, members in views.items():
    print(f"  {target}: {', '.join(members)}")
sys.exit(0 if ok else 1)
EOF
