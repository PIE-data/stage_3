import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('matrix', Path(__file__).with_name('node-task-matrix.py'))
matrix = importlib.util.module_from_spec(spec)
spec.loader.exec_module(matrix)


class MatrixTests(unittest.TestCase):
    def test_completed_work_only_and_deduplication(self):
        base = dict(node_id='andrea', worker_id='w1', roles='crawl,index,search', design='B', level='INFO', ts='2026-12-09T10:00:00Z')
        crawl = dict(base, task_id='crawl:1342', message='completed crawl:1342 attempt 2 in 9 ms')
        index = dict(base, task_id='index:1342', message='completed index:1342 attempt 1 in 8 ms')
        search = dict(base, request_id='r1', message="search q='sea' -> 0 result(s) of 1 visible books, index version 1, term owners {} (3 ms)")
        records = [crawl, crawl, index, search,
                   dict(base, task_id='crawl:7', message='claimed crawl:7 attempt 1'),
                   dict(base, request_id='health', message='health request'),
                   dict(base, task_id='index:8', message='completed index:9 attempt 1 in 8 ms'),
                   dict(search, node_id='ivan', worker_id='w2', design='A')]
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'worker.log'
            path.write_text('non-json\n' + '\n'.join(map(json.dumps, records)), encoding='utf-8')
            rows, ignored = matrix.build([path], [('ivan', 'w2')], 'B')
        self.assertEqual(ignored, 1)
        self.assertEqual([r['node_id'] for r in rows], ['andrea', 'ivan'])
        self.assertEqual([rows[0][f'{role}_count'] for role in matrix.ROLES], [1, 1, 1])
        self.assertEqual([rows[1][f'{role}_count'] for role in matrix.ROLES], [0, 0, 0])
        self.assertEqual(rows[0]['crawl_id'], 'crawl:1342')
        self.assertEqual(rows[0]['search_id'], 'r1')
        self.assertEqual(rows[0]['crawl_line'], 2)

    def test_invalid_or_failed_records(self):
        self.assertIsNone(matrix.classify({'level':'WARN', 'task_id':'index:1', 'message':'completed index:1 attempt 1 in 1 ms'}))
        self.assertIsNone(matrix.classify({'level':'INFO', 'message':"search q='x' -> 1 result(s)"}))


if __name__ == '__main__':
    unittest.main()
