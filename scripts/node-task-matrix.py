#!/usr/bin/env python3
"""Build evidence of completed application work from Stage 3 worker JSON logs."""
import argparse
import csv
import json
import re
import sys
from pathlib import Path

ROLES = ('crawl', 'index', 'search')
TASK = re.compile(r'^completed ((crawl|index):\d+) attempt \d+ in \d+ ms$')
SEARCH = re.compile(r"^search q='.*' -> \d+ result\(s\)", re.DOTALL)


def classify(record):
    message = record.get('message', '')
    if not isinstance(message, str) or record.get('level') != 'INFO':
        return None
    match = TASK.match(message)
    if match and record.get('task_id') == match[1]:
        return match[2], match[1]
    if SEARCH.match(message) and record.get('request_id'):
        return 'search', str(record['request_id'])
    return None


def build(paths, expected=(), design=None):
    workers = set(expected)
    evidence = {}
    ignored = 0
    for path in paths:
        with path.open(encoding='utf-8') as stream:
            for line_no, line in enumerate(stream, 1):
                try:
                    r = json.loads(line)
                except json.JSONDecodeError:
                    ignored += 1
                    continue
                if not isinstance(r, dict):
                    ignored += 1
                    continue
                if design and r.get('design') != design:
                    continue
                node, worker = r.get('node_id'), r.get('worker_id')
                if not node or not worker or not r.get('roles'):
                    continue  # infrastructure/non-worker records are not application evidence
                key = (str(node), str(worker))
                workers.add(key)
                result = classify(r)
                if result:
                    role, identifier = result
                    evidence.setdefault((key, role), {}).setdefault(identifier, {
                        'id': identifier, 'ts': r.get('ts', ''),
                        'source': str(path), 'line': line_no,
                    })
    rows = []
    for node, worker in sorted(workers):
        row = {'node_id': node, 'worker_id': worker}
        for role in ROLES:
            items = evidence.get(((node, worker), role), {})
            first = next(iter(items.values()), {})
            row.update({f'{role}_count': len(items), f'{role}_id': first.get('id', ''),
                        f'{role}_ts': first.get('ts', ''),
                        f'{role}_source': first.get('source', ''),
                        f'{role}_line': first.get('line', '')})
        rows.append(row)
    return rows, ignored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('logs', nargs='+', type=Path, help='Worker log files from one run/design')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--design', choices=['A', 'B'], required=True)
    parser.add_argument('--expect-worker', action='append', default=[], metavar='NODE/WORKER',
                        help='Include an expected worker even when its logs are missing; repeat as needed')
    parser.add_argument('--infrastructure', action='append', default=[], metavar='NAME',
                        help='List supporting services separately in the JSON summary; repeat as needed')
    args = parser.parse_args()
    expected = []
    for value in args.expect_worker:
        parts = value.split('/', 1)
        if len(parts) != 2 or not all(parts):
            parser.error('--expect-worker requires NODE/WORKER')
        expected.append(tuple(parts))
    rows, ignored = build(args.logs, expected, args.design)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fields = ['node_id', 'worker_id'] + [f'{role}_{field}' for role in ROLES
              for field in ('count', 'id', 'ts', 'source', 'line')]
    with args.output.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    missing = [{'node_id': row['node_id'], 'worker_id': row['worker_id'],
                'roles_without_evidence': [role for role in ROLES if not row[f'{role}_count']]}
               for row in rows if any(not row[f'{role}_count'] for role in ROLES)]
    complete = bool(rows) and not missing
    summary = {'design': args.design, 'workers': len(rows), 'complete': complete,
               'missing_evidence': missing, 'ignored_non_json_lines': ignored,
               'supporting_infrastructure': args.infrastructure,
               'expected_workers_supplied': bool(expected),
               'scope': 'Only supplied logs; counts are distinct IDs per worker and role, not cluster throughput.'}
    summary_path = args.output.with_suffix('.summary.json')
    summary_path.write_text(json.dumps(summary, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(summary, indent=2))
    return 0 if complete else 1


if __name__ == '__main__':
    sys.exit(main())
