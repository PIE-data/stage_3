"""Tests for the Stage 3 integrity reconciler; no cluster required."""
import copy
import hashlib
import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import reconcile as r

H = 'a' * 64
B = 'b' * 64
URL = 'http://worker'
QUERY = 'sea'
BODY = {'total': 1, 'offset': 0, 'limit': 10, 'results': [{'book_id': 1}]}
DIGEST = hashlib.sha256(json.dumps(BODY).encode()).hexdigest()


def response(body, code=200, **extra):
    return {'status': code, 'body': body, **extra}


def snapshots():
    doc = response({'book_id': 1, 'header_sha256': H, 'body_sha256': B, 'checksums_valid': True})
    tasks = {f'{role}:1': response({'task_id': f'{role}:1', 'state': 'DONE', 'attempt': 1,
                                   'owner_node': 'n1', 'owner_worker': 'w1'}) for role in ('crawl','index')}
    base = {'schema': 1, 'run_id': 'test', 'design': 'A', 'expected_ids': [1],
            'reference': {QUERY: {'sha256': DIGEST, 'total': 1}}, 'stable_queries': True,
            'backends': {URL: {'documents': {'1': doc}, 'tasks': tasks,
                               'summary': response({'documents': 1})}},
            'index_stats': {URL: response({'design':'A','local_version':4,'published_version':4,'lag':0,'books_indexed':1})},
            'search': {URL: {QUERY: response(BODY, sha256=DIGEST, index_version='4', request_id='r1')}}}
    return [dict(copy.deepcopy(base), phase=phase) for phase in r.PHASES]


class ReconcileTests(unittest.TestCase):
    def test_preserved(self):
        report = r.compare(snapshots())
        self.assertTrue(report['final_checks_passed'])
        self.assertEqual(report['document_counts'], {'preserved': 1})

    def test_temporary_outage_and_retry(self):
        s = snapshots()
        s[1]['backends'][URL]['documents']['1'] = {'status': 0}
        s[1]['search'][URL][QUERY] = {'status': 503}
        s[2]['backends'][URL]['tasks']['crawl:1']['body'].update(attempt=2, owner_worker='w2')
        report = r.compare(s)
        self.assertTrue(report['final_checks_passed'])
        self.assertEqual(report['document_counts'], {'temporarily_inaccessible': 1})
        self.assertEqual(report['query_counts']['during'], {'unavailable': 1})
        self.assertEqual(report['retried_tasks'][0]['task_id'], 'crawl:1')

    def test_missing_not_same_as_unreachable(self):
        for read, expected in [(response({'error':'document_not_found'},404),'missing_after_recovery'),
                               (response({'error':'not_found'},404),'inconclusive_after_recovery'),
                               ({'status':0},'inconclusive_after_recovery')]:
            with self.subTest(expected=expected):
                s=snapshots(); s[2]['backends'][URL]['documents']['1']=read
                result=r.compare(s)
                self.assertFalse(result['final_checks_passed'])
                self.assertEqual(result['document_counts'],{expected:1})

    def test_changed_hash(self):
        s=snapshots(); s[2]['backends'][URL]['documents']['1']['body']['body_sha256']='c'*64
        self.assertEqual(r.compare(s)['document_counts'], {'corrupt_or_changed':1})

    def test_duplicates_stale_and_wrong_results(self):
        for mutation, outcome in [({'index_version':'3'},'stale'),({'sha256':'c'*64},'wrong_result'),
                                  ({'body':{'total':2,'offset':0,'limit':10,'results':[{'book_id':1}]*2}},'duplicated')]:
            with self.subTest(outcome=outcome):
                s=snapshots(); s[2]['search'][URL][QUERY].update(mutation)
                result=r.compare(s)
                self.assertFalse(result['final_checks_passed'])
                self.assertEqual(result['query_counts']['after'],{outcome:1})

    def test_dynamic_corpus(self):
        s=snapshots()
        for snap in s: snap['stable_queries']=False
        s[1]['search'][URL][QUERY]['sha256']='c'*64
        self.assertEqual(r.compare(s)['query_counts']['during'], {'unverified_dynamic':1})

    def test_manifest_count_and_incomplete_tasks(self):
        s=snapshots(); s[2]['backends'][URL]['summary']['body']['documents']=2
        s[2]['backends'][URL]['tasks']['index:1']['body']['state']='CLAIMED'
        result=r.compare(s)
        self.assertFalse(result['final_checks_passed']); self.assertFalse(result['manifest_count_matches'])
        self.assertEqual(result['incomplete_after_tasks'][0]['task_id'],'index:1')

    def test_index_lag(self):
        s=snapshots(); s[2]['index_stats'][URL]['body']['lag']=1
        self.assertFalse(r.compare(s)['final_checks_passed'])

    def test_mixed_runs_rejected(self):
        s=snapshots(); s[1]['run_id']='another'
        with self.assertRaises(ValueError): r.compare(s)

    def test_http_capture(self):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path.startswith('/search?'):
                    body=BODY
                elif self.path.startswith('/admin/documents/'):
                    body=snapshots()[0]['backends'][URL]['documents']['1']['body']
                elif self.path=='/internal/index/stats': body={'design':'B','index_version':4,'visible_books':1}
                elif self.path=='/admin/tasks/summary': body={'documents':1}
                elif self.path.startswith('/admin/tasks/'):
                    body={'task_id':self.path.rsplit('/',1)[1],'state':'DONE','attempt':1}
                else: body={'status':'READY'}
                self.send_response(200); self.send_header('X-Index-Version','4')
                self.send_header('X-Request-ID','req'); self.send_header('X-Served-By','n/w')
                self.end_headers(); self.wfile.write(json.dumps(body).encode())
            def log_message(self,*args): pass
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True); thread.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp); manifest=root/'manifest.txt'; manifest.write_text('1\n')
                ref=root/'expected.tsv'; ref.write_text(f'{DIGEST}\t1\tsea\n')
                base=f'http://127.0.0.1:{server.server_port}'
                args=SimpleNamespace(manifest=manifest,expected=ref,query=None,backend=[base],search_backend=None,
                                     gateway=None,run_id='http-test',design='B',stable_queries=True,timeout=2,parallel=2)
                snaps=[]
                for phase in r.PHASES:
                    args.phase=phase; args.output=root/(phase+'.json'); r.capture(args)
                    snaps.append(json.loads(args.output.read_text()))
                self.assertTrue(r.compare(snaps)['final_checks_passed'])
        finally:
            server.shutdown(); server.server_close(); thread.join()


if __name__=='__main__': unittest.main()
