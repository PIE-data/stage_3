#!/usr/bin/env bash
# Collect worker logs and resource-monitor output from every lab PC on the client PC, then pack
# everything for the trip off the lab PCs (they are erased at shutdown), issues #1 #8 #9.
#
# On every PC, once per session, after `source ~/s3env.sh` (leave it running in its own terminal):
#   python3 -m http.server 8091 --directory ~/s3-cluster
# On the client PC (first HOSTS address):
#   bash scripts/lab-collect.sh logs A results/integrity/lab-A-5pc-01
#     -> <dir>/logs/<node>/worker-1.log for every node of hosts.json (design A runtime)
#   bash scripts/lab-collect.sh monitor lab-A-5pc-bench results/monitoring/lab-A-5pc-bench
#     -> <dir>/<node>/... (scripts/monitor.py output written to ~/s3-cluster/monitor/<run id>)
#   bash scripts/lab-collect.sh pack <name> <path>...
#     -> ~/outbox/<name>-<UTC time>.tar.gz and a copy on the Windows desktop
set -euo pipefail
cd "$(dirname "$0")/.."

HOSTS_FILE="${HOSTS_FILE:-$HOME/hosts.json}"
PORT="${PORT:-8091}"
nodes() { python3 -c 'import json, sys; [print(k, v) for k, v in json.load(open(sys.argv[1])).items()]' "$HOSTS_FILE"; }

case "${1:-}" in
  logs)
    design="${2:?design A or B}" out="${3:?output directory}"
    d=$(echo "$design" | tr 'AB' 'ab')
    while read -r node ip; do
      mkdir -p "$out/logs/$node"
      for n in 1 2 3; do
        url="http://$ip:$PORT/cluster-$d-$node/workers/logs/worker-$n.log"
        if curl -fsS -m 30 -o "$out/logs/$node/worker-$n.log" "$url" 2>/dev/null; then
          echo "$node worker-$n.log $(wc -l <"$out/logs/$node/worker-$n.log") lines"
        else
          rm -f "$out/logs/$node/worker-$n.log"
          [ "$n" = 1 ] && echo "MISSING $url" >&2
        fi
      done
      curl -fsS -m 10 -o "$out/logs/$node/status.json" "http://$ip:7101/status" 2>/dev/null \
        || { rm -f "$out/logs/$node/status.json"; echo "$node: /status not reachable" >&2; }
    done < <(nodes)
    ;;
  monitor)
    run="${2:?run id}" out="${3:?output directory}"
    while read -r node ip; do
      mkdir -p "$out/$node"
      for f in run.json summary.json host.csv interfaces.csv processes.csv process-network.csv; do
        curl -fsS -m 30 -o "$out/$node/$f" "http://$ip:$PORT/monitor/$run/$f" 2>/dev/null || rm -f "$out/$node/$f"
      done
      echo "$node: $(find "$out/$node" -type f | wc -l) files"
    done < <(nodes)
    ;;
  pack)
    name="${2:?archive name}"; shift 2
    [ "$#" -gt 0 ] || { echo "list the paths to pack" >&2; exit 2; }
    mkdir -p "$HOME/outbox"
    archive="$HOME/outbox/$name-$(date -u +%Y%m%dT%H%M%SZ).tar.gz"
    tar czf "$archive" "$@"
    desktop=$(wslpath "$(cmd.exe /c 'echo %USERPROFILE%' 2>/dev/null | tr -d '\r')")/Desktop
    cp "$archive" "$desktop/" 2>/dev/null || true
    ls -l "$archive"
    echo "Copy it off this PC NOW (USB, or: cd ~/outbox && python3 -m http.server 8090)."
    ;;
  *)
    sed -n 2,16p "$0"; exit 2 ;;
esac
