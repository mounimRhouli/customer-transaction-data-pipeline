"""Integration tests against a disposable PostgreSQL analytics database."""
import os
import tempfile
import unittest
from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession
from spark.transform import build_metrics, refresh_database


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

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE'), 'requires disposable test database')
    def test_rerun_and_rollback(self):
        count, customers, categories, transactions, daily = build_metrics(self.spark, self.sample)
        refresh_database(customers, categories, count, transactions, daily)
        refresh_database(customers, categories, count, transactions, daily)
        with self.assertRaises(ValueError):
            refresh_database(customers, categories, count + 1, transactions, daily)
        with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                              user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT COUNT(*), SUM(transaction_count), SUM(total_amount) FROM customer_metrics')
                self.assertEqual(tuple(cur.fetchone()), (3, 6, 344.50))


if __name__ == '__main__':
    unittest.main()
