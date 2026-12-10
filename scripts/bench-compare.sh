#!/usr/bin/env bash
# Benchmark of ONE deployment (design A or B, one configuration), issue #8; method in docs/BENCHMARK.md.
# Run it once per design and configuration, from a client machine that is not a cluster node.
#
#   DESIGN=B CONFIG=lab-2pc URL=http://<gateway>:8080/api ADMIN=http://<worker>:7101 \
#     BACKENDS=http://<pc1>:7101,http://<pc2>:7101 bash scripts/bench-compare.sh
#
# Required: DESIGN (A|B), CONFIG (name of the configuration, e.g. lab-2pc, lab-4pc, local-3w),
#           URL (public search base: <URL>/search is called; behind the gateway use .../api).
# Optional: LOAD=1 (cluster empty: measure ingestion + indexing of the load), REPS (3), CONCURRENCY ("1 8 32"), WARMUP (10), DURATION (60), RAMP_STEPS (1,2,4,8,16,32,64),
#           STEP_DURATION (30), EXPECTED (results/bench/expected-tier1000.tsv), QUERIES (bench/queries-tier1000.txt),
#           ADMIN (a worker url: completes tier 1000 and waits for the index before measuring),
#           PROBES (file from 'probes') + BACKENDS or CONSUL: freshness, first, on a cluster loaded with 900 books.
# Results: results/bench/<CONFIG>/<DESIGN>/... (one folder per run, runs.csv = run id → folder),
#          results/bench/<CONFIG>/<DESIGN>/aggregate.csv (mean and sd over the repetitions).
set -euo pipefail
cd "$(dirname "$0")/.."

: "${DESIGN:?set DESIGN=A or DESIGN=B}"
: "${CONFIG:?set CONFIG, e.g. lab-2pc}"
: "${URL:?set URL, the search base url}"
REPS="${REPS:-3}"
CONCURRENCY="${CONCURRENCY:-1 8 32}"
WARMUP="${WARMUP:-10}"
DURATION="${DURATION:-60}"
RAMP_STEPS="${RAMP_STEPS:-1,2,4,8,16,32,64}"
STEP_DURATION="${STEP_DURATION:-30}"
QUERIES="${QUERIES:-bench/queries-tier1000.txt}"
EXPECTED="${EXPECTED:-results/bench/expected-tier1000.tsv}"
PROBES="${PROBES:-}"

JAR=bench-client/target/bench-client.jar
[ -f "$JAR" ] || { echo "missing $JAR: run 'mvn -q package -DskipTests' first" >&2; exit 1; }
[ -f "$EXPECTED" ] || { echo "missing $EXPECTED: capture it first from the reference (docs/BENCHMARK.md §3)" >&2; exit 1; }
bench() { java -jar "$JAR" "$@"; }

OUT="results/bench/$CONFIG/$DESIGN"
mkdir -p "$OUT"
{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "commit: $(git rev-parse --short HEAD)"
  echo "design: $DESIGN  config: $CONFIG  url: $URL"
  echo "client host: $(hostname)"
  uname -a
  lscpu 2>/dev/null | grep -E 'Model name|^CPU\(s\)' || true
  free -h 2>/dev/null | head -2 || true
  java -version 2>&1 | head -1
} > "$OUT/client-host.txt"

# Design A: a DONE index task is published as a delta; each search worker applies it a moment
# later. Wait until every listed backend reports lag 0, so neither freshness nor verify starts
# behind a backlog of deltas (design B reports no lag and passes at once).
wait_lag0() {
  [ -n "${BACKENDS:-}" ] || return 0
  for b in ${BACKENDS//,/ }; do
    until curl -fsS "$b/status" | python3 -c '
import re, sys
lags = [int(x) for x in re.findall(r"\"lag\":\s*(\d+)", sys.stdin.read())]
sys.exit(0 if all(l == 0 for l in lags) else 1)'; do echo "  waiting for $b to apply the last deltas..."; sleep 2; done
  done
}

# 0. Ingestion and indexing throughput (brief §4.2), only with LOAD=1 on an EMPTY cluster: the
#    first 900 books of tier 1000 (all 1000 without PROBES), timed from the job submission to
#    the last crawl and index task, then until every backend reports lag 0.
if [ "${LOAD:-0}" = "1" ]; then
  : "${ADMIN:?set ADMIN, a worker url with /admin routes}"
  if [ -n "$PROBES" ]; then count=(--count 900); else count=(); fi
  bench ingest --admin "$ADMIN" --manifest 1000 "${count[@]}" ${BACKENDS:+--backends "$BACKENDS"} \
    --out "$OUT/ingest" --label "$DESIGN-$CONFIG-ingest"
fi

# 1. Freshness first: the probe books must not be in the index yet, so the cluster is loaded
#    with the first 900 books of tier 1000 only (POST /admin/jobs?manifest=1000&count=900).
#    Each probe book becomes indexed by the measurement, so it runs once per deployment.
if [ -n "$PROBES" ]; then
  : "${ADMIN:?set ADMIN, a worker url with /admin routes}"
  wait_lag0
  if [ -n "${CONSUL:-}" ]; then where=(--consul "$CONSUL"); else where=(--backends "${BACKENDS:?set BACKENDS or CONSUL}"); fi
  bench freshness --admin "$ADMIN" "${where[@]}" --probes "$PROBES" --out "$OUT/freshness" --label "$DESIGN-$CONFIG-freshness"
fi

# 2. Complete tier 1000 (idempotent: books with a crawl task are skipped) and wait until every
#    crawl and index task is DONE or FAILED, so all designs are measured on the same index state.
if [ -n "${ADMIN:-}" ]; then
  curl -fsS -X POST "$ADMIN/admin/jobs?manifest=1000" >/dev/null
  echo "waiting for crawl and index tasks to finish..."
  until curl -fsS "$ADMIN/admin/tasks/summary" | python3 -c '
import json, sys
t = json.load(sys.stdin)["tasks"]
busy = sum(n for states in t.values() for s, n in states.items() if s in ("PENDING", "CLAIMED"))
failed = sum(states.get("FAILED", 0) for states in t.values())
print(f"  open tasks: {busy}, failed: {failed}", file=sys.stderr)
sys.exit(0 if busy == 0 else 1)'; do sleep 10; done
fi

wait_lag0

# 3. Query equivalence before speed: stop if this deployment does not answer like the reference.
bench verify --url "$URL" --expected "$EXPECTED" --out "$OUT/verify" --label "$DESIGN-$CONFIG-verify"
different=$(grep -o '"different": [0-9]*' "$OUT/verify/summary.json" | grep -o '[0-9]*$')
if [ "$different" != "0" ]; then
  echo "$different queries differ from the reference: see $OUT/verify/differences.csv; no load runs" >&2
  exit 1
fi

for r in $(seq "$REPS"); do
  # 4. Fixed concurrency levels, answers checked during the load.
  for c in $CONCURRENCY; do
    bench search --url "$URL" --queries "$QUERIES" --expected "$EXPECTED" --concurrency "$c" \
      --warmup "$WARMUP" --duration "$DURATION" --out "$OUT/search-c$c-r$r" --label "$DESIGN-$CONFIG-search-c$c"
  done
  # 5. Ramp to saturation.
  bench ramp --url "$URL" --queries "$QUERIES" --expected "$EXPECTED" --steps "$RAMP_STEPS" \
    --step-duration "$STEP_DURATION" --out "$OUT/ramp-r$r" --label "$DESIGN-$CONFIG-ramp"
done

bench aggregate --runs "$OUT" --out "$OUT/aggregate.csv"
echo "results in $OUT (runs.csv maps run ids to folders)"
