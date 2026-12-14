"""Exercise pg_dump/pg_restore only against a disposable database server."""
import os
import subprocess
import tempfile
import unittest
import uuid
from pathlib import Path

import psycopg2
from psycopg2 import sql


class BackupRestoreTests(unittest.TestCase):
    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE') == '1' and os.environ.get('PIPELINE_TEST_BACKUP') == '1', 'requires disposable database server and PostgreSQL clients')
    def test_backup_restores_transaction_totals(self):
        host, user, password = (os.environ[key] for key in ('PIPELINE_DB_HOST', 'PIPELINE_DB_USER', 'PIPELINE_DB_PASSWORD'))
        source = os.environ['PIPELINE_DB_NAME']
        target = 'restore_' + uuid.uuid4().hex + '_test'
        seed_id = 'backup_' + uuid.uuid4().hex
        port = os.environ.get('PIPELINE_DB_PORT', '5432')
        env = {**os.environ, 'PGPASSWORD': password}
        admin = psycopg2.connect(host=host, port=port, user=user, password=password, dbname='postgres')
        admin.autocommit = True
        created = False
        seeded = False
        try:
            with psycopg2.connect(host=host, port=port, user=user, password=password, dbname=source) as conn:
                with conn.cursor() as cursor:
                    cursor.execute("INSERT INTO transactions (transaction_id,customer_id,transaction_date,category,amount) VALUES (%s,'backup-test','2025-01-01','backup-test',12.34)", (seed_id,))
                    seeded = True
            with tempfile.TemporaryDirectory() as directory:
                archive = str(Path(directory) / 'analytics.dump')
                subprocess.run(['pg_dump', '-h', host, '-p', port, '-U', user, '-d', source,
                                '--format=custom', '--no-owner', '--no-privileges', '-f', archive], env=env, check=True)
                with admin.cursor() as cursor:
                    cursor.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(target)))
                    created = True
                subprocess.run(['pg_restore', '-h', host, '-p', port, '-U', user, '-d', target,
                                '--no-owner', '--no-privileges', '--exit-on-error', archive], env=env, check=True)
                totals = []
                for database in (source, target):
                    conn = psycopg2.connect(host=host, port=port, user=user, password=password, dbname=database)
                    try:
                        with conn.cursor() as cursor:
                            cursor.execute('SELECT COUNT(*), COALESCE(SUM(amount),0) FROM transactions')
                            totals.append(cursor.fetchone())
                    finally:
                        conn.close()
                self.assertEqual(totals[0], totals[1])
        finally:
            if seeded:
                with psycopg2.connect(host=host, port=port, user=user, password=password, dbname=source) as conn:
                    with conn.cursor() as cursor:
                        cursor.execute('DELETE FROM transactions WHERE transaction_id=%s', (seed_id,))
            if created:
                with admin.cursor() as cursor:
                    cursor.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(target)))
            admin.close()
