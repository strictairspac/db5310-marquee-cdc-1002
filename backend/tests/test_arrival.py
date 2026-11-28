"""Segmented arrival reception, sealing and replay handoff tests.

Run against a scratch MySQL 8.0 / MariaDB schema:

    PYTHONPATH=backend \
    GB5310_TEST_MYSQL_URL='mysql+pymysql://root@127.0.0.1:13306/workflow_test?charset=utf8mb4' \
    python -m unittest discover -s backend/tests -v
"""

import os
import threading
import time
import unittest

os.environ.setdefault('AUTH_KEY', 'arrival-test-key')
os.environ.setdefault('REDIS_URL', 'redis://127.0.0.1:1/0')

from fastapi import HTTPException  # noqa: E402
from sqlalchemy import URL, create_engine, func, select, text  # noqa: E402
from sqlalchemy.engine import make_url  # noqa: E402

TEST_URL = os.getenv('GB5310_TEST_MYSQL_URL',
                     'mysql+pymysql://root@127.0.0.1:13306/workflow_test?charset=utf8mb4')

from src.models.tables import arrival_lines, cases, runs, schema  # noqa: E402
from src.services import arrival, domain, workflow  # noqa: E402

engine = create_engine(TEST_URL, pool_size=10)
workflow.engine = engine
arrival.engine = engine


class _Cache:
    def __init__(self):
        self.wakes = 0

    def lpush(self, *_args):
        self.wakes += 1

    def ltrim(self, *_args):
        pass


workflow.cache = _Cache()


def _count(conn, table):
    return conn.execute(select(func.count()).select_from(table)).scalar_one()


class ArrivalTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        url = make_url(TEST_URL)
        server = URL.create(url.drivername, username=url.username, password=url.password,
                            host=url.host, port=url.port, query=dict(url.query))
        with create_engine(server).connect() as conn:
            conn.execute(text(f'CREATE DATABASE IF NOT EXISTS {url.database} CHARACTER SET utf8mb4'))

    def setUp(self):
        schema.drop_all(engine)
        schema.create_all(engine)
        self.case_id = workflow.make_case('分段到货测试', {
            'checkpoints': [{'stream': 'NORTH', 'sequence': 2}],
            'snapshot': [{'stream': 'NORTH', 'sign_id': 'N-01', 'sequence': 2, 'content': '桂花米酿｜22元'}],
            'events': [],
        }, 'operator')['id']

    def event(self, seq, sign_id='N-02', content='烤梨｜14元', operation='put', batch=1):
        return {'batch': batch, 'stream': 'NORTH', 'sequence': seq, 'event_id': f'E-{seq}',
                'sign_id': sign_id, 'operation': operation, 'content': content}

    def send(self, total, pairs, case_id=None):
        return arrival.receive_segment(case_id or self.case_id, total,
                                       [{'line': n, 'event': e} for n, e in pairs], 'operator')

    def test_segments_register_total_and_report_missing(self):
        result = self.send(4, [(1, self.event(3)), (2, self.event(4))])
        self.assertEqual(result['total_lines'], 4)
        self.assertEqual(result['received'], 2)
        self.assertEqual(result['missing'], [3, 4])
        self.assertFalse(result['sealed'])
        self.assertIsNone(result['run_id'])
        status = arrival.status(self.case_id)
        self.assertEqual(status['missing'], [3, 4])
        self.assertEqual(len(status['packages']), 1)
        self.assertEqual(status['packages'][0]['outcome'], 'accepted')
        self.assertEqual(status['packages'][0]['total_lines'], 4)

    def test_resegmented_retransmission_reuses_identical_lines(self):
        self.send(4, [(1, self.event(3)), (2, self.event(4)), (3, self.event(5))])
        result = self.send(4, [(2, self.event(4)), (3, self.event(5)), (4, self.event(6))])
        self.assertEqual(result['received'], 4)
        self.assertEqual(result['missing'], [])
        self.assertEqual(result['packages'][-1]['new_lines'], 1)
        with engine.connect() as conn:
            self.assertEqual(_count(conn, arrival_lines), 4)

    def test_identical_resubmission_is_duplicate(self):
        self.send(2, [(1, self.event(3))])
        result = self.send(2, [(1, self.event(3))])
        self.assertEqual(result['packages'][-1]['outcome'], 'duplicate')
        self.assertEqual(result['received'], 1)

    def test_overlapping_mismatch_rejects_whole_segment(self):
        self.send(4, [(1, self.event(3)), (2, self.event(4))])
        with self.assertRaises(HTTPException) as ctx:
            self.send(4, [(2, self.event(4, content='烤梨｜15元')), (3, self.event(5))])
        self.assertEqual(ctx.exception.status_code, 409)
        status = arrival.status(self.case_id)
        self.assertEqual(status['received'], 2, '整段退回后新行不得入账')
        self.assertEqual(status['missing'], [3, 4])
        self.assertEqual(status['packages'][-1]['outcome'], 'rejected')

    def test_total_lines_mismatch_rejected(self):
        self.send(4, [(1, self.event(3))])
        with self.assertRaises(HTTPException) as ctx:
            self.send(5, [(2, self.event(4))])
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(arrival.status(self.case_id)['received'], 1)

    def test_invalid_lines_rejected(self):
        with self.assertRaises(HTTPException) as ctx:
            self.send(4, [(5, self.event(3))])
        self.assertEqual(ctx.exception.status_code, 422)
        with self.assertRaises(HTTPException) as ctx:
            self.send(4, [(1, self.event(3)), (1, self.event(9))])
        self.assertEqual(ctx.exception.status_code, 422)
        bad = self.event(3)
        bad['operation'] = 'modify'
        with self.assertRaises(HTTPException) as ctx:
            self.send(4, [(1, bad)])
        self.assertEqual(ctx.exception.status_code, 422)
        self.assertIn('原文件第 1 行', str(ctx.exception.detail))
        unknown = self.event(3)
        unknown['stream'] = 'EAST'
        with self.assertRaises(HTTPException) as ctx:
            self.send(4, [(1, unknown)])
        self.assertEqual(ctx.exception.status_code, 422)
        self.assertEqual(arrival.status(self.case_id)['received'], 0)

    def test_seal_before_any_segment(self):
        with self.assertRaises(HTTPException) as ctx:
            arrival.seal(self.case_id, 'operator')
        self.assertEqual(ctx.exception.status_code, 409)

    def test_seal_with_missing_lines_not_enqueued(self):
        self.send(3, [(1, self.event(3)), (2, self.event(4))])
        with self.assertRaises(HTTPException) as ctx:
            arrival.seal(self.case_id, 'operator')
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertIn('3', ctx.exception.detail)
        with engine.connect() as conn:
            self.assertEqual(_count(conn, runs), 0)
        self.assertFalse(arrival.status(self.case_id)['sealed'])

    def test_seal_hands_lines_to_replay_in_order(self):
        self.send(4, [(3, self.event(5, sign_id='N-03', content='青团｜12元')),
                      (4, self.event(6, sign_id='N-01', content='', operation='delete'))])
        self.send(4, [(1, self.event(3)), (2, self.event(4, content='烤梨｜13元'))])
        result = arrival.seal(self.case_id, 'operator')
        self.assertTrue(result['sealed'])
        run_id = result['run_id']
        self.assertIsNotNone(run_id)
        self.assertEqual(arrival.status(self.case_id)['run_id'], run_id)
        with engine.connect() as conn:
            payload = conn.execute(select(cases.c.payload).where(cases.c.id == self.case_id)).scalar_one()
        self.assertEqual([event['sequence'] for event in payload['events']], [3, 4, 5, 6],
                         '封包后事件按原行号排列')
        claimed_run, token, replay_payload = workflow.claim()
        self.assertEqual(claimed_run, run_id)
        report = domain.solve(replay_payload, engine)
        workflow.finish(run_id, token, result=report)
        self.assertEqual(report['metrics']['已提交事件数'], 4)
        self.assertEqual(report['metrics']['在用牌面数'], 2)
        signs = {row['牌面编号']: row['当前内容'] for row in report['sections'][0]['rows']}
        self.assertEqual(signs, {'N-02': '烤梨｜13元', 'N-03': '青团｜12元'})
        with engine.connect() as conn:
            row = conn.execute(select(runs).where(runs.c.id == run_id)).mappings().first()
        self.assertEqual(row['status'], 'complete')

    def test_seal_retry_does_not_requeue(self):
        self.send(2, [(1, self.event(3)), (2, self.event(4))])
        first = arrival.seal(self.case_id, 'operator')
        second = arrival.seal(self.case_id, 'operator')
        self.assertEqual(first['run_id'], second['run_id'])
        with engine.connect() as conn:
            self.assertEqual(_count(conn, runs), 1)

    def test_post_seal_accepts_only_identical_resubmission(self):
        self.send(2, [(1, self.event(3)), (2, self.event(4))])
        arrival.seal(self.case_id, 'operator')
        result = self.send(2, [(1, self.event(3)), (2, self.event(4))])
        self.assertEqual(result['packages'][-1]['outcome'], 'duplicate')
        with self.assertRaises(HTTPException) as ctx:
            self.send(2, [(2, self.event(4, content='烤梨｜15元'))])
        self.assertEqual(ctx.exception.status_code, 409)
        with self.assertRaises(HTTPException) as ctx:
            self.send(3, [(1, self.event(3))])
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(arrival.status(self.case_id)['received'], 2)

    def test_concurrent_identical_segments_are_idempotent(self):
        pairs = [(n, self.event(n + 2)) for n in range(1, 6)]
        errors = []

        def send():
            try:
                self.send(5, pairs)
            except Exception as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        threads = [threading.Thread(target=send) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        status = arrival.status(self.case_id)
        self.assertEqual(status['received'], 5)
        self.assertEqual(status['missing'], [])

    def test_concurrent_segment_and_seal_follow_arrival_order(self):
        self.send(10, [(n, self.event(n + 2)) for n in range(1, 5)])
        errors = []

        def send_rest():
            try:
                self.send(10, [(n, self.event(n + 2)) for n in range(5, 11)])
            except Exception as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        def seal_until_complete():
            for _ in range(300):
                try:
                    arrival.seal(self.case_id, 'operator')
                    return
                except HTTPException as exc:
                    if exc.status_code != 409:
                        errors.append(exc)
                        return
                    time.sleep(0.01)
            errors.append(AssertionError('seal never succeeded'))

        threads = [threading.Thread(target=send_rest), threading.Thread(target=seal_until_complete)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        status = arrival.status(self.case_id)
        self.assertTrue(status['sealed'])
        self.assertEqual(status['received'], 10)
        with engine.connect() as conn:
            self.assertEqual(_count(conn, runs), 1, '并发下重试封包不得重复排队')

    def test_unknown_case(self):
        with self.assertRaises(HTTPException) as ctx:
            arrival.status(999999)
        self.assertEqual(ctx.exception.status_code, 404)
        with self.assertRaises(HTTPException) as ctx:
            self.send(2, [(1, self.event(3))], case_id=999999)
        self.assertEqual(ctx.exception.status_code, 404)


if __name__ == '__main__':
    unittest.main()
