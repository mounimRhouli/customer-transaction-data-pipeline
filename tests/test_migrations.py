import os
import unittest
import uuid
from pathlib import Path

import psycopg2
from psycopg2 import sql


class MigrationTests(unittest.TestCase):
    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE'), 'requires disposable test database')
    def test_upgrade_existing_data_and_repeat_migrations(self):
        conn = psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                                user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD'])
        try:
            with conn.cursor() as cur:
                schema = 'migration_' + uuid.uuid4().hex
                cur.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
                cur.execute(sql.SQL('SET LOCAL search_path TO {}').format(sql.Identifier(schema)))
                cur.execute('CREATE TABLE pipeline_runs (run_id TEXT PRIMARY KEY)')
                cur.execute('CREATE TABLE transactions (transaction_id TEXT PRIMARY KEY, customer_id TEXT, transaction_date DATE, category TEXT, amount NUMERIC(18,2))')
                cur.execute('CREATE TABLE transaction_staging (run_id TEXT, transaction_id TEXT, customer_id TEXT NOT NULL, transaction_date DATE NOT NULL, category TEXT NOT NULL, amount NUMERIC(18,2) NOT NULL)')
                cur.execute("INSERT INTO transactions VALUES ('T1','C1','2025-01-01','Books',12.50)")
                for name in ('005_run_totals.sql', '006_versioned_changes.sql'):
                    migration = (Path(__file__).resolve().parents[1] / 'postgres' / 'migrations' / name).read_text(encoding='utf-8')
                    cur.execute(migration)
                    cur.execute(migration)
                cur.execute("SELECT version, payload->>'operation', payload->>'amount' FROM transaction_versions WHERE transaction_id='T1'")
                self.assertEqual(cur.fetchone(), (0, 'UPSERT', '12.50'))
                cur.execute("INSERT INTO transaction_staging (run_id, transaction_id, version, operation) VALUES ('r','T1',1,'DELETE')")
                cur.execute("SELECT published_total FROM pipeline_runs LIMIT 1")
        finally:
            conn.rollback()
            conn.close()
