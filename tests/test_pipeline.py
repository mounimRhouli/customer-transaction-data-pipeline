"""Integration tests against a disposable PostgreSQL analytics database."""
import os
import tempfile
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg2
from psycopg2.extensions import cursor as PgCursor
from pyspark.sql import SparkSession, functions as F
from spark.transform import build_metrics, record_run, record_failure
from spark.validation import ValidationError, validate_csv
from spark.staging import publish_staged
from unittest.mock import patch
from spark.verify import main as verify_results
from dashboard.app import render as render_dashboard


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master('local[2]').config('spark.sql.shuffle.partitions', '4').appName('pipeline-tests').getOrCreate()
        cls.sample = str(Path(__file__).resolve().parent / 'fixtures' / 'transactions.csv')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_sample_aggregations(self):
        count, customers, categories, transactions, daily = build_metrics(self.spark, self.sample)
        self.assertEqual(count, 6)
        customer = {row.customer_id: row for row in customers.collect()}['C001']
        self.assertEqual(customer.transaction_count, 3)
        self.assertEqual(str(customer.total_amount), '90.50')
        self.assertEqual(sum(row.transaction_count for row in categories.collect()), 6)

    def test_duplicate_id_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.csv'
            path.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,Books,1.00\nT1,C2,2025-01-01,Books,2.00\n')
            with self.assertRaises(ValueError):
                build_metrics(self.spark, str(path))

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') and os.environ.get('PIPELINE_TEST_JDBC'), 'requires JDBC and a disposable test database')
    def test_rerun_and_rollback(self):
        count, customers, categories, transactions, daily = build_metrics(self.spark, self.sample)
        publish_staged(transactions, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
        publish_staged(transactions, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
        with self.assertRaises(ValueError):
            publish_staged(transactions, count + 1, str(uuid.uuid4()), 'snapshot')
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT COUNT(*), SUM(transaction_count), SUM(total_amount) FROM customer_metrics')
                self.assertEqual(tuple(cur.fetchone()), (3, 6, 344.50))
        with tempfile.TemporaryDirectory() as directory:
            subset = Path(directory) / 'subset.csv'
            subset.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,Books,1.00\n')
            new_count, new_customers, new_categories, new_transactions, new_daily = build_metrics(self.spark, str(subset))
            publish_staged(new_transactions, new_count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT category FROM category_metrics')
                self.assertEqual(cur.fetchall(), [('Books',)])
        publish_staged(transactions, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE'), 'requires disposable test database')
    def test_quality_failure_is_recorded(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'invalid.csv'
            path.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,Books,-1\n')
            record_run(run_id, str(path), 'incremental')
            try:
                validate_csv(path)
            except ValidationError as exc:
                record_failure(run_id, exc)
            else:
                self.fail('Expected invalid transaction to be rejected')
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT status, input_count, quality_report, load_mode FROM pipeline_runs WHERE run_id=%s', (run_id,))
                status, count, report, mode = cur.fetchone()
                self.assertEqual((status, count), ('failed', 1))
                self.assertEqual(mode, 'incremental')
                self.assertEqual(report['errors']['invalid_amount'], 1)
                self.assertEqual(report['examples']['invalid_amount'], [2])

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') and os.environ.get('PIPELINE_TEST_JDBC'), 'requires JDBC and a disposable test database')
    def test_incremental_updates_late_data_and_reruns(self):
        count, customers, categories, transactions, daily = build_metrics(self.spark, self.sample)
        publish_staged(transactions, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / 'batch.csv'
            batch.write_text('transaction_id,customer_id,transaction_date,category,amount,version,operation\nT001,C001,2025-01-02,Books,35.00,2,UPSERT\nT999,C004,2024-01-01,Books,10.00,1,UPSERT\n')
            count, customers, categories, transactions, daily = build_metrics(self.spark, str(batch), mode='incremental')
            for _ in range(2):
                publish_staged(transactions, count, str(uuid.uuid4()), 'incremental')
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT COUNT(*), SUM(amount) FROM transactions')
                self.assertEqual(tuple(cur.fetchone()), (7, 359.50))
                cur.execute("SELECT amount FROM transactions WHERE transaction_id='T001'")
                self.assertEqual(cur.fetchone()[0], 35)

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') and os.environ.get('PIPELINE_TEST_JDBC'), 'requires JDBC and a disposable test database')
    def test_versioned_deletes_stale_replays_and_conflicts(self):
        count, _, _, snapshot, _ = build_metrics(self.spark, self.sample)
        publish_staged(snapshot, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
        header = 'transaction_id,customer_id,transaction_date,category,amount,version,operation\n'
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / 'changes.csv'
            def apply(row):
                batch.write_text(header + row + '\n')
                size, _, _, changes, _ = build_metrics(self.spark, str(batch), mode='incremental')
                publish_staged(changes, size, str(uuid.uuid4()), 'incremental')
            apply('T001,C001,2025-01-02,Books,35.00,2,UPSERT')
            apply('T001,C001,2025-01-02,Books,1.00,1,UPSERT')
            with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                                  user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT amount FROM transactions WHERE transaction_id='T001'")
                    self.assertEqual(cur.fetchone()[0], 35)
            apply('T001,,,,,3,DELETE')
            with self.assertRaisesRegex(ValueError, 'explicit reset approval'):
                publish_staged(snapshot, 6, str(uuid.uuid4()), 'snapshot')
            apply('T001,C001,2025-01-02,Books,35.00,2,UPSERT')
            apply('T001,,,,,3,DELETE')
            with self.assertRaisesRegex(ValueError, 'Equal version'):
                apply('T001,C001,2025-01-02,Books,40.00,3,UPSERT')
            with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                                  user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM transactions WHERE transaction_id='T001'")
                    self.assertEqual(cur.fetchone()[0], 0)
                    cur.execute("SELECT version, payload->>'operation' FROM transaction_versions WHERE transaction_id='T001'")
                    self.assertEqual(cur.fetchone(), (3, 'DELETE'))
            apply('T001,C001,2025-01-02,Books,40.00,4,UPSERT')
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT amount FROM transactions WHERE transaction_id='T001'")
                self.assertEqual(cur.fetchone()[0], 40)

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') and os.environ.get('PIPELINE_TEST_JDBC'), 'requires JDBC and a disposable test database')
    def test_delete_last_transaction_publishes_empty_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'data.csv'
            path.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,Books,1.00\n')
            count, _, _, data, _ = build_metrics(self.spark, str(path))
            publish_staged(data, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
            path.write_text('transaction_id,customer_id,transaction_date,category,amount,version,operation\nT1,,,,,1,DELETE\n')
            count, _, _, data, _ = build_metrics(self.spark, str(path), mode='incremental')
            run_id = str(uuid.uuid4())
            with patch.dict(os.environ, {'AIRFLOW_CTX_DAG_RUN_ID': run_id}):
                record_run(run_id, str(path), 'incremental')
                publish_staged(data, count, run_id, 'incremental')
                verify_results()
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT COUNT(*) FROM transactions')
                self.assertEqual(cur.fetchone()[0], 0)

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') and os.environ.get('PIPELINE_TEST_JDBC'), 'requires JDBC and a disposable test database')
    def test_concurrent_versions_preserve_the_newest(self):
        count, _, _, snapshot, _ = build_metrics(self.spark, self.sample)
        publish_staged(snapshot, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
        with tempfile.TemporaryDirectory() as directory:
            frames = []
            for version, amount in ((1, '10.00'), (2, '20.00')):
                path = Path(directory) / f'batch-{version}.csv'
                path.write_text('transaction_id,customer_id,transaction_date,category,amount,version,operation\n' +
                                f'T001,C001,2025-01-02,Books,{amount},{version},UPSERT\n')
                size, _, _, changes, _ = build_metrics(self.spark, str(path), mode='incremental')
                frames.append((size, changes))
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(publish_staged, changes, size, str(uuid.uuid4()), 'incremental') for size, changes in frames]
                for future in futures:
                    future.result(timeout=120)
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT amount, version FROM transactions JOIN transaction_versions USING (transaction_id) WHERE transaction_id='T001'")
                self.assertEqual(cur.fetchone(), (20, 2))
                cur.execute('SELECT SUM(total_amount) FROM category_metrics')
                self.assertEqual(cur.fetchone()[0], 334.50)

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') and os.environ.get('PIPELINE_TEST_JDBC'), 'requires JDBC and a disposable test database')
    def test_dashboard_reads_one_snapshot_during_concurrent_change(self):
        count, _, _, snapshot, _ = build_metrics(self.spark, self.sample)
        publish_staged(snapshot, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)
        real_connect = psycopg2.connect
        class RacingCursor(PgCursor):
            def execute(self, query, params=None):
                self.first_totals = query.startswith('SELECT COUNT(*), COALESCE(SUM(amount),0)')
                return super().execute(query, params)
            def fetchone(self):
                result = super().fetchone()
                if self.first_totals:
                    self.first_totals = False
                    with real_connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                                      user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as other:
                        with other.cursor() as cur:
                            cur.execute("UPDATE category_metrics SET total_amount=145 WHERE category='Books'")
                return result
        try:
            with patch('dashboard.app.psycopg2.connect', side_effect=lambda **kwargs: real_connect(cursor_factory=RacingCursor, **kwargs)):
                page = render_dashboard()
            self.assertIn('69.00', page)
            self.assertNotIn('145.00', page)
        finally:
            publish_staged(snapshot, count, str(uuid.uuid4()), 'snapshot', allow_snapshot_reset=True)

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') and os.environ.get('PIPELINE_TEST_JDBC'), 'requires JDBC and a disposable test database')
    def test_jdbc_staging_publish_and_rollback(self):
        count, _, _, transactions, _ = build_metrics(self.spark, self.sample)
        run_id = str(uuid.uuid4())
        publish_staged(transactions, count, run_id, 'snapshot', allow_snapshot_reset=True)
        publish_staged(transactions.withColumn('version', F.lit(1).cast('long')), count, str(uuid.uuid4()), 'incremental')
        with self.assertRaises(ValueError):
            publish_staged(transactions, count + 1, str(uuid.uuid4()), 'snapshot')
        conflicting = transactions.unionByName(
            transactions.filter(F.col('transaction_id') == 'T001')
            .withColumn('amount', F.lit('99.00').cast('decimal(18,2)')))
        with self.assertRaisesRegex(ValueError, 'Conflicting staged values'):
            publish_staged(conflicting, count, str(uuid.uuid4()), 'snapshot')
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT COUNT(*), SUM(amount) FROM transactions')
                self.assertEqual(tuple(cur.fetchone()), (6, 344.50))
                cur.execute('SELECT COUNT(*) FROM transaction_staging')
                self.assertEqual(cur.fetchone()[0], 0)


if __name__ == '__main__':
    unittest.main()
