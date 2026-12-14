import tempfile
import unittest
import os
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch
import psycopg2
from spark.batch import already_processed, batch_files, main


class BatchTests(unittest.TestCase):
    def test_batch_files_are_sorted_and_ignore_other_files(self):
        with tempfile.TemporaryDirectory() as directory:
            for name in ('b.csv', 'a.csv', 'ignore.tmp'):
                (Path(directory) / name).touch()
            self.assertEqual([p.name for p in batch_files(directory)], ['a.csv', 'b.csv'])

    def test_lookup_is_parameterized_and_returns_database_result(self):
        cursor = MagicMock()
        cursor.fetchone.return_value = (True,)
        self.assertTrue(already_processed(cursor, 'checksum'))
        self.assertEqual(cursor.execute.call_args.args[1], ('checksum',))

    def test_no_new_batches_are_skipped_and_lock_connection_closed(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [(True,), (True,)]
        @contextmanager
        def snapshot(_):
            yield '/tmp/stable.csv', 'known-checksum'
        env = {'PIPELINE_LOAD_MODE': 'incremental', 'PIPELINE_DB_HOST': 'db', 'PIPELINE_DB_NAME': 'd',
               'PIPELINE_DB_USER': 'u', 'PIPELINE_DB_PASSWORD': 'p'}
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / 'batch.csv').touch()
            with patch.dict(os.environ, env, clear=True), patch('spark.batch.psycopg2.connect', return_value=connection), \
                 patch('spark.batch.input_snapshot', snapshot), patch('spark.batch.process') as process:
                self.assertEqual(main(directory), 99)
                process.assert_not_called()
        connection.close.assert_called_once()

    @unittest.skipUnless(os.environ.get('PIPELINE_TEST_DATABASE'), 'requires disposable test database')
    def test_checksum_deduplication_starts_over_after_snapshot(self):
        conn = psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                                user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD'])
        try:
            with conn.cursor() as cursor:
                checksum = uuid.uuid4().hex
                now = datetime.now(timezone.utc)
                cursor.execute("INSERT INTO pipeline_runs (run_id,status,load_mode,input_file,input_sha256,started_at,completed_at) VALUES (%s,'success','incremental','test',%s,%s,%s)", (str(uuid.uuid4()), checksum, now + timedelta(days=2), now + timedelta(days=2)))
                self.assertTrue(already_processed(cursor, checksum))
                cursor.execute("INSERT INTO pipeline_runs (run_id,status,load_mode,input_file,started_at,completed_at) VALUES (%s,'success','snapshot','test',%s,%s)", (str(uuid.uuid4()), now + timedelta(days=3), now + timedelta(days=3)))
                self.assertFalse(already_processed(cursor, checksum))
        finally:
            conn.rollback()
            conn.close()
