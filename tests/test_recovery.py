import unittest
import os
import uuid
from datetime import datetime, timedelta, timezone
import psycopg2
from ops.recovery import cleanup, eligible, inspect


class RecoveryTests(unittest.TestCase):
    def test_only_old_terminal_runs_are_eligible(self):
        now = datetime.now(timezone.utc)
        old = now - timedelta(hours=25)
        self.assertTrue(eligible('failed', old, now, 24))
        self.assertTrue(eligible('success', old, now, 24))
        self.assertFalse(eligible('running', old, now, 24))
        self.assertFalse(eligible('failed', now, now, 24))
        self.assertFalse(eligible(None, None, now, 24))

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE'), 'requires disposable test database')
    def test_inspect_dry_run_cleanup_and_protect_running(self):
        run_id, running_id = str(uuid.uuid4()), str(uuid.uuid4())
        conn = psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                                user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD'])
        try:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO pipeline_runs (run_id, status, input_file, started_at, completed_at) VALUES (%s, 'failed', 'test', now() - interval '27 hours', now() - interval '26 hours'), (%s, 'running', 'test', now() - interval '27 hours', NULL)", (run_id, running_id))
                cur.execute("INSERT INTO transaction_staging (run_id,transaction_id,customer_id,transaction_date,category,amount) VALUES (%s,'T','C','2025-01-01','Test',1)", (run_id,))
            self.assertIn(run_id, [row['run_id'] for row in inspect(conn, 24)])
            self.assertEqual(cleanup(conn, run_id, 24)['rows'], 1)
            with self.assertRaises(ValueError):
                cleanup(conn, running_id, 24, True)
            self.assertEqual(cleanup(conn, run_id, 24, True)['rows'], 1)
            self.assertEqual(cleanup(conn, run_id, 24)['rows'], 0)
        finally:
            conn.rollback()
            conn.close()
