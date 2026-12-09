#!/usr/bin/env python3
"""Record public search responses continuously across manually marked fault phases."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import build_opener, ProxyHandler


HTTP = build_opener(ProxyHandler({}))
PHASES = ("baseline", "fault", "recovery", "after")


def now():
    return datetime.now(timezone.utc).isoformat()


def append_json(path, row):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(descriptor, (json.dumps(row, separators=(",", ":")) + "\n").encode())
    finally:
        os.close(descriptor)


def phase_at(path, instant_ns):
    phase = "baseline"
    for line in path.read_text().splitlines():
        event = json.loads(line)
        if event["time_ns"] <= instant_ns:
            phase = event["phase"]
    return phase


def reference(path, query):
    matches = []
    for line in path.read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t", 2)
        if len(parts) != 3 or not re.fullmatch(r"[0-9a-f]{64}", parts[0]) or not parts[1].isdigit():
            raise ValueError(f"Invalid reference row in {path}: {line[:80]}")
        if parts[2] == query:
            matches.append((parts[0], int(parts[1])))
    if len(matches) != 1:
        raise ValueError(f"Expected exactly one reference for {query!r} in {path}; found {len(matches)}")
    return matches[0]


def classify(body, headers, expected_total, minimum_version, expected_sha=None):
    try:
        value = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return "incomplete", "response is not valid JSON", None
    if not isinstance(value, dict):
        return "incomplete", "response is not an object", None
    total, offset, limit, results = (value.get(key) for key in ("total", "offset", "limit", "results"))
    if (not all(type(n) is int for n in (total, offset, limit)) or total < 0 or offset < 0
            or limit <= 0 or not isinstance(results, list) or len(results) > limit
            or (results and total < offset + len(results))
            or (total > offset and not results)):
        return "incomplete", "invalid pagination or result count", None
    details = {"total": total, "result_count": len(results)}
    if expected_total is not None and total != expected_total:
        return "incomplete", "total differs from the declared stable reference", details
    if expected_sha is not None and hashlib.sha256(body).hexdigest() != expected_sha:
        return "incomplete", "body SHA-256 differs from the reference", details
    if minimum_version is not None:
        try:
            version = int(headers.get("X-Index-Version", ""))
        except ValueError:
            return "incomplete", "missing or invalid index version", details
        if version < minimum_version:
            return "stale", "index version below declared minimum", details
    return "success", "", details


def sample(url, timeout, expected_total=None, minimum_version=None, expected_sha=None):
    started_ns = time.time_ns()
    started = time.monotonic()
    row = {"time_ns": started_ns, "utc": now(), "url": url}
    try:
        try:
            response = HTTP.open(url, timeout=timeout)
        except HTTPError as error:
            response = error
        with response:
            row.update(status=response.status, request_id=response.headers.get("X-Request-ID"),
                       served_by=response.headers.get("X-Served-By"),
                       index_version=response.headers.get("X-Index-Version"))
            body = response.read()
            row["body_sha256"] = hashlib.sha256(body).hexdigest()
            row["body_bytes"] = len(body)
            if response.status != 200:
                row.update(outcome="failure", reason=f"HTTP {response.status}", body_excerpt=body[:256].decode("utf-8", "replace"))
            else:
                outcome, reason, details = classify(body, response.headers, expected_total, minimum_version, expected_sha)
                if outcome == "success" and (not row["request_id"] or not row["served_by"]):
                    outcome, reason = "incomplete", "missing gateway request or worker identity"
                row.update(outcome=outcome, reason=reason)
                if details:
                    row.update(details)
    except (URLError, TimeoutError, OSError, http.client.IncompleteRead) as error:
        timed_out = isinstance(error, TimeoutError) or isinstance(getattr(error, "reason", None), TimeoutError)
        row.update(status=0, outcome="timeout" if timed_out else "failure",
                   reason=f"{type(error).__name__}: {error}")
    row["latency_ms"] = round((time.monotonic() - started) * 1000, 3)
    return row


def summarise(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["phase"]].append(row)
    return {phase: {"attempts": len(items), "outcomes": dict(Counter(item["outcome"] for item in items)),
                    "statuses": dict(Counter(str(item["status"]) for item in items)),
                    "latency_ms_p50": percentile([item["latency_ms"] for item in items], 0.50),
                    "latency_ms_p95": percentile([item["latency_ms"] for item in items], 0.95)}
            for phase, items in groups.items()}


def percentile(values, proportion):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, int((len(ordered) - 1) * proportion + 0.999999))]


def run(args):
    if urlsplit(args.gateway).scheme not in ("http", "https") or not urlsplit(args.gateway).netloc:
        raise ValueError("--gateway must be an absolute HTTP(S) URL")
    expected_sha = None
    expected_total = args.expect_total
    if args.expected is not None:
        expected_sha, reference_total = reference(args.expected, args.query)
        if expected_total is not None and expected_total != reference_total:
            raise ValueError("--expect-total disagrees with --expected for this query")
        expected_total = reference_total
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    events = output / "events.jsonl"
    events.touch()
    # Benchmark references were captured with limit=10; the raw body includes pagination.
    parameters = {"q": args.query}
    if expected_sha is not None:
        parameters["limit"] = 10
    url = args.gateway.rstrip("/") + "/api/search?" + urlencode(parameters)
    meta = {"run_id": output.name, "started_utc": now(), "gateway": args.gateway,
            "query": args.query, "interval_s": args.interval, "timeout_s": args.timeout,
            "duration_s": args.duration, "expected_total": expected_total,
            "expected_file": str(args.expected.resolve()) if args.expected else None,
            "expected_sha256": expected_sha,
            "minimum_index_version": args.min_index_version,
            "retries": args.retries, "retry_delay_s": args.retry_delay,
            "method": "one synchronous operation per interval with explicitly recorded retry attempts"}
    (output / "run.json").write_text(json.dumps(meta, indent=2) + "\n")
    print(f"Recording in {output} (mark phases from another terminal)", flush=True)
    started = time.monotonic()
    next_sample = started
    counts = Counter()
    rows = []
    request_seq = 0
    try:
        with (output / "queries.jsonl").open("w") as stream:
            while args.duration is None or time.monotonic() - started < args.duration:
                current = time.monotonic()
                if current < next_sample:
                    time.sleep(min(next_sample - current, 0.1))
                    continue
                request_seq += 1
                for attempt in range(args.retries + 1):
                    row = sample(url, args.timeout, expected_total, args.min_index_version, expected_sha)
                    row.update(phase=phase_at(events, row["time_ns"]), request_seq=request_seq,
                               attempt=attempt, is_retry=attempt > 0)
                    stream.write(json.dumps(row) + "\n")
                    stream.flush()
                    counts[row["outcome"]] += 1
                    rows.append(row)
                    if row["outcome"] not in ("failure", "timeout") or attempt == args.retries:
                        break
                    time.sleep(args.retry_delay)
                next_sample = max(next_sample + args.interval, time.monotonic())
    except KeyboardInterrupt:
        pass
    finally:
        # Remote SSH can deliver an event after some affected samples were written.
        # Reconcile the raw rows against final event timestamps before summarising.
        if events.exists():
            for row in rows:
                row["phase"] = phase_at(events, row["time_ns"])
            with (output / "queries.jsonl").open("w") as stream:
                for row in rows:
                    stream.write(json.dumps(row) + "\n")
        summary = {"run_id": output.name, "ended_utc": now(), "total_attempts": len(rows),
                   "operations": request_seq, "retry_attempts": sum(item["is_retry"] for item in rows),
                   "by_phase": summarise(rows), "completed": True}
        (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(f"Recorded {len(rows)} attempts: {dict(counts)}; see {output / 'summary.json'}", flush=True)


def mark(args):
    output = args.output.resolve()
    if not (output / "run.json").is_file() or not (output / "events.jsonl").is_file():
        raise ValueError("--output must be an existing chaos run directory")
    if (output / "summary.json").exists():
        raise ValueError("This run has already ended")
    event = {"time_ns": time.time_ns(), "utc": now(), "phase": args.phase,
             "note": args.note or ""}
    append_json(output / "events.jsonl", event)
    print(json.dumps(event))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    recording = commands.add_parser("run")
    recording.add_argument("--output", type=Path, required=True, help="New directory for raw evidence")
    recording.add_argument("--gateway", default="http://127.0.0.1:8080")
    recording.add_argument("--query", required=True, help="Stable query with a known reference total")
    recording.add_argument("--expect-total", type=int)
    recording.add_argument("--expected", type=Path, help="Benchmark TSV of SHA-256, total and query (limit=10)")
    recording.add_argument("--min-index-version", type=int)
    recording.add_argument("--interval", type=float, default=0.25)
    recording.add_argument("--timeout", type=float, default=3)
    recording.add_argument("--duration", type=float, help="Seconds; omit to stop with Ctrl+C")
    recording.add_argument("--retries", type=int, default=0, help="Retry failed or timed out attempts")
    recording.add_argument("--retry-delay", type=float, default=0.1)
    marker = commands.add_parser("mark")
    marker.add_argument("--output", type=Path, required=True)
    marker.add_argument("--phase", choices=PHASES[1:], required=True)
    marker.add_argument("--note")
    args = parser.parse_args()
    if args.command == "run":
        if args.interval <= 0 or args.timeout <= 0 or (args.duration is not None and args.duration <= 0):
            parser.error("interval, timeout and duration must be positive")
        if args.retries < 0 or args.retry_delay < 0:
            parser.error("retries and retry delay cannot be negative")
        if args.expect_total is not None and args.expect_total < 0:
            parser.error("--expect-total cannot be negative")
        if args.min_index_version is not None and args.min_index_version < 0:
            parser.error("--min-index-version cannot be negative")
    try:
        run(args) if args.command == "run" else mark(args)
    except (OSError, ValueError) as error:
        parser.exit(1, f"Chaos recording failed: {error}\n")


if __name__ == "__main__":
    main()
