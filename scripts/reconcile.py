#!/usr/bin/env python3
"""Capture read-only integrity evidence and compare three phases of one Stage 3 run."""
import argparse
import concurrent.futures
import hashlib
import http.client
import json
import re
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

SHA = re.compile(r'[0-9a-f]{64}\Z')
PHASES = ('before', 'during', 'after')


def now():
    return datetime.now(timezone.utc).isoformat()


def load_ids(path):
    ids = [int(x.strip()) for x in path.read_text(encoding='utf-8-sig').splitlines()
           if x.strip() and not x.lstrip().startswith('#')]
    if not ids or any(x <= 0 for x in ids) or len(ids) != len(set(ids)):
        raise ValueError('Manifest must contain unique positive book IDs')
    return ids


def load_reference(path):
    result = {}
    for line in path.read_text(encoding='utf-8-sig').splitlines():
        if not line.strip() or line.startswith('#'):
            continue
        digest, total, query = line.split('\t', 2)
        if not SHA.fullmatch(digest) or not total.isdigit() or not query or query in result:
            raise ValueError(f'Invalid or repeated reference query: {query}')
        result[query] = {'sha256': digest, 'total': int(total)}
    if not result:
        raise ValueError('Empty reference file')
    return result


def read_http(base, route, timeout):
    at = now()
    try:
        try:
            response = urlopen(Request(base.rstrip('/') + route, headers={'Accept': 'application/json'}), timeout=timeout)
        except HTTPError as exc:
            response = exc
        with response:
            raw = response.read()
            try:
                body = json.loads(raw)
            except (ValueError, UnicodeError):
                body = None
            return {'at': at, 'status': response.status, 'body': body,
                    'sha256': hashlib.sha256(raw).hexdigest(),
                    'index_version': response.headers.get('X-Index-Version'),
                    'request_id': response.headers.get('X-Request-ID'),
                    'served_by': response.headers.get('X-Served-By')}
    except (OSError, URLError, TimeoutError, http.client.HTTPException) as exc:
        return {'at': at, 'status': 0, 'error': str(exc)}


def capture(args):
    ids, refs = load_ids(args.manifest), load_reference(args.expected)
    queries = args.query or list(refs)
    if any(q not in refs for q in queries) or len(set(queries)) != len(queries):
        raise ValueError('Queries must be unique and present in the reference TSV')
    refs = {q: refs[q] for q in queries}
    if len(set(args.backend)) != len(args.backend) or not set(args.search_backend or args.backend) <= set(args.backend):
        raise ValueError('Backends must be unique; search backends must be listed in --backend')
    search_backends = args.search_backend or args.backend
    targets = list(dict.fromkeys(search_backends + ([args.gateway] if args.gateway else [])))
    snap = {'schema': 1, 'run_id': args.run_id, 'design': args.design, 'phase': args.phase,
            'started_utc': now(), 'expected_ids': ids, 'reference': refs,
            'backends': {}, 'search': {}, 'index_stats': {}, 'stable_queries': args.stable_queries}
    def get(base, route):
        return read_http(base, route, args.timeout)
    def collect_backend(base):
        status = get(base, '/status')
        summary = get(base, '/admin/tasks/summary')
        result = {'status': status, 'summary': summary,
                  'ready': get(base, '/health/ready'), 'documents': {}, 'tasks': {}}
        # Avoid thousands of repeated timeouts against a dead backend. Preserve unknown evidence.
        if summary['status'] != 200:
            result['skipped'] = 'Admin summary unavailable; individual reads not attempted'
            return result
        def book(book_id):
            doc = get(base, f'/admin/documents/{book_id}')
            tasks = {f'{role}:{book_id}': get(base, f'/admin/tasks/{role}:{book_id}')
                     for role in ('crawl', 'index')}
            return str(book_id), doc, tasks
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as pool:
            for key, doc, tasks in pool.map(book, ids):
                result['documents'][key] = doc
                result['tasks'].update(tasks)
        return result
    def collect_queries(base):
        prefix = '/api/search' if base == args.gateway else '/search'
        return {q: get(base, prefix + '?' + urlencode({'q': q, 'limit': 10})) for q in queries}
    # Capture nodes and queries concurrently. Each response has its own timestamp: not atomic.
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(args.backend)+len(targets)) as pool:
        jobs = {base: pool.submit(collect_backend, base) for base in args.backend}
        search_jobs = {base: pool.submit(collect_queries, base) for base in targets}
        snap['backends'] = {base: job.result() for base, job in jobs.items()}
        snap['search'] = {base: job.result() for base, job in search_jobs.items()}
        stats_jobs = {base: pool.submit(get, base, '/internal/index/stats') for base in search_backends}
        snap['index_stats'] = {base: job.result() for base, job in stats_jobs.items()}
    snap['ended_utc'] = now()
    write_json(args.output, snap)
    print(f'Captured {args.phase}: {args.output}')
    return 0


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False)+'\n', encoding='utf-8')


def doc_state(read, book_id):
    code = read.get('status')
    body = read.get('body')
    if code == 404 and isinstance(body, dict) and body.get('error') == 'document_not_found':
        return 'missing', None
    if code != 200 or not isinstance(body, dict):
        return 'unavailable', None
    hashes = (body.get('header_sha256'), body.get('body_sha256'))
    if (str(body.get('book_id')) != str(book_id) or body.get('checksums_valid') is not True
            or not all(isinstance(x, str) and SHA.fullmatch(x) for x in hashes)):
        return 'corrupt', None
    return 'valid', hashes


def docs_for(snap, book_id):
    return {base: doc_state(node.get('documents', {}).get(str(book_id), {}), book_id)
            for base, node in snap['backends'].items()}


def query_state(read, ref, min_version=None, check_reference=True):
    if read.get('status') != 200:
        return 'unavailable'
    body = read.get('body')
    if not isinstance(body, dict) or not isinstance(body.get('results'), list):
        return 'invalid'
    hits = body['results']
    if any(not isinstance(hit, dict) or type(hit.get('book_id')) is not int for hit in hits):
        return 'invalid'
    ids = [hit['book_id'] for hit in hits]
    if len(set(ids)) != len(ids):
        return 'duplicated'
    total, offset, limit = (body.get(k) for k in ('total', 'offset', 'limit'))
    if (any(type(x) is not int for x in (total, offset, limit)) or total < 0 or offset != 0
            or limit != 10 or len(hits) != min(total, limit)):
        return 'invalid'
    try:
        version = int(read['index_version'])
        if version < 0:
            return 'invalid'
    except (KeyError, TypeError, ValueError):
        return 'invalid'
    if min_version is not None and version < min_version:
        return 'stale'
    if not check_reference:
        return 'unverified_dynamic'
    if total != ref['total'] or read.get('sha256') != ref['sha256']:
        return 'wrong_result'
    return 'correct'


def task_reads(snap, task_id):
    return [read['body'] for node in snap['backends'].values()
            if (read := node.get('tasks', {}).get(task_id, {})).get('status') == 200
            and isinstance(read.get('body'), dict) and read['body'].get('task_id') == task_id]


def compare(snaps):
    before, during, after = snaps
    for s, phase in zip(snaps, PHASES):
        if (s.get('phase') != phase or any(s.get(k) != before.get(k) for k in
                ('schema', 'run_id', 'design', 'expected_ids', 'reference', 'stable_queries'))
                or set(s['backends']) != set(before['backends']) or set(s['search']) != set(before['search'])
                or set(s['index_stats']) != set(before['index_stats'])):
            raise ValueError('Snapshots must use the same run, design, manifest, targets and queries, in phase order')
    ids = before['expected_ids']
    documents, queries, retries, incomplete_tasks = [], [], [], []
    for book_id in ids:
        phase_reads = [docs_for(s, book_id) for s in snaps]
        baseline_hashes = {h for state, h in phase_reads[0].values() if state == 'valid'}
        final_hashes = {h for state, h in phase_reads[2].values() if state == 'valid'}
        states = {phase: {base: state for base, (state, _) in reads.items()}
                  for phase, reads in zip(PHASES, phase_reads)}
        all_final = list(states['after'].values())
        observed_hashes = [{h for state, h in reads.values() if state == 'valid'} for reads in phase_reads]
        corrupt = any('corrupt' in p.values() for p in states.values()) or len(set().union(*observed_hashes)) > 1
        if corrupt or (baseline_hashes and final_hashes and baseline_hashes != final_hashes):
            outcome = 'corrupt_or_changed'
        elif all_final and all(x == 'missing' for x in all_final):
            outcome = 'missing_after_recovery' if baseline_hashes else 'never_confirmed_stored'
        elif not all_final or any(x != 'valid' for x in all_final):
            outcome = 'inconclusive_after_recovery'
        elif baseline_hashes and any(x != 'valid' for x in states['during'].values()):
            outcome = 'temporarily_inaccessible'
        else:
            outcome = 'preserved' if baseline_hashes else 'newly_stored'
        documents.append({'book_id': book_id, 'outcome': outcome, 'states': states,
                          'hashes': {p: sorted(h) for p,h in zip(PHASES, observed_hashes)}})
        for role in ('crawl', 'index'):
            task_id = f'{role}:{book_id}'
            histories = [task_reads(s, task_id) for s in snaps]
            final = histories[-1]
            if len(final) != len(after['backends']) or any(t.get('state') != 'DONE' for t in final):
                incomplete_tasks.append({'task_id': task_id, 'after': final})
            if any(type(t.get('attempt')) is int and t['attempt'] > 1 for h in histories for t in h):
                retries.append({'task_id': task_id, 'history': dict(zip(PHASES, histories)),
                                'completed_after': bool(final) and all(t.get('state') == 'DONE' for t in final)})
    for base in before['search']:
        for q, ref in before['reference'].items():
            first = before['search'][base].get(q, {})
            try:
                version = int(first['index_version']) if first.get('status') == 200 else None
            except (KeyError, ValueError, TypeError):
                version = None
            for phase, snap in zip(PHASES, snaps):
                read = snap['search'][base].get(q, {})
                # Final oracle describes the complete corpus; earlier phases may legitimately differ.
                check_ref = phase == 'after' or before['stable_queries']
                state = query_state(read, ref, version if phase != 'before' else None, check_ref)
                queries.append({'phase': phase, 'target': base, 'query': q, 'outcome': state,
                                'index_version': read.get('index_version'), 'request_id': read.get('request_id'),
                                'served_by': read.get('served_by')})
    doc_counts = dict(Counter(d['outcome'] for d in documents))
    query_counts = {p: dict(Counter(q['outcome'] for q in queries if q['phase']==p)) for p in PHASES}
    counts = {base: node.get('summary', {}).get('body', {}) for base,node in after['backends'].items()}
    # Compare manifest cardinality on every recovered backend. Extra IDs are not necessarily duplicates.
    count_ok = all(isinstance(x, dict) and x.get('documents') == len(ids) for x in counts.values())
    index_checks = {}
    for base, read in after['index_stats'].items():
        stats = read.get('body')
        stats = stats if isinstance(stats, dict) else {}
        design_a = after['design'] == 'A'
        version = stats.get('local_version' if design_a else 'index_version')
        books = stats.get('books_indexed' if design_a else 'visible_books')
        index_checks[base] = {'books': books, 'version': version, 'lag': stats.get('lag'),
                              'passed': read.get('status') == 200 and stats.get('design') == after['design']
                              and books == len(ids) and type(version) is int and version > 0
                              and (not design_a or (stats.get('lag') == 0 and version == stats.get('published_version')))}
    versions = {x['version'] for x in index_checks.values() if x['passed']}
    index_ok = bool(index_checks) and all(x['passed'] for x in index_checks.values()) and len(versions) == 1
    clean = (all(d['outcome'] in ('preserved','newly_stored','temporarily_inaccessible') for d in documents)
             and all(q['outcome']=='correct' for q in queries if q['phase']=='after')
             and not incomplete_tasks and count_ok and index_ok)
    return {'run_id': before['run_id'], 'design': before['design'], 'final_checks_passed': clean,
            'document_counts': doc_counts, 'query_counts': query_counts, 'documents': documents,
            'queries': queries, 'retried_tasks': retries, 'incomplete_after_tasks': incomplete_tasks,
            'final_cluster_counts': counts, 'manifest_count_matches': count_ok,
            'final_index_checks': index_checks, 'index_checks_passed': index_ok,
            'index_stats_by_phase': {p: s['index_stats'] for p,s in zip(PHASES,snaps)},
            'limitations': ['Sequential book reads within each backend are not atomic; use a quiescent final phase.',
                            'Missing on all recovered backends is observed absence, not proof of irreversible loss.',
                            'Replicated copies and task retries are not duplicate logical books. Query pages detect repeated IDs; keyed document API cannot enumerate hidden duplicates.',
                            'Retry snapshots show attempts/owners; correlate exact lease expiry and takeover with worker logs.',
                            'Availability between snapshots requires continuous chaos query logs.']}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest='command', required=True)
    c = sub.add_parser('capture')
    for name in ('run-id','phase','design'):
        opts = {'choices': PHASES} if name=='phase' else {'choices': ('A','B')} if name=='design' else {}
        c.add_argument('--'+name, required=True, **opts)
    for name in ('manifest','expected','output'):
        c.add_argument('--'+name, required=True, type=Path)
    c.add_argument('--backend', action='append', required=True, help='Internal worker URL; repeat for each worker')
    c.add_argument('--search-backend', action='append', help='Search-role worker URL; default all backends')
    c.add_argument('--gateway', help='Public gateway URL, without /api')
    c.add_argument('--query', action='append', help='Select reference queries; default all')
    c.add_argument('--stable-queries', action='store_true', help='Assert reference applies in all three phases')
    c.add_argument('--timeout', type=float, default=3)
    c.add_argument('--parallel', type=int, default=8)
    a = sub.add_parser('compare')
    for name in (*PHASES,'output'):
        a.add_argument('--'+name, required=True, type=Path)
    args = p.parse_args()
    try:
        if args.command=='capture':
            if args.timeout<=0 or args.parallel<1:
                p.error('Positive timeout and parallelism required')
            return capture(args)
        report = compare([json.loads(getattr(args,p).read_text(encoding='utf-8')) for p in PHASES])
        write_json(args.output, report)
        print(json.dumps({k:report[k] for k in ('run_id','design','final_checks_passed','document_counts','query_counts')},indent=2))
        return 0 if report['final_checks_passed'] else 1
    except (ValueError, OSError, KeyError) as exc:
        p.error(str(exc))


if __name__ == '__main__':
    sys.exit(main())
