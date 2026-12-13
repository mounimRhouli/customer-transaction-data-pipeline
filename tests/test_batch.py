import tempfile
import unittest
import os
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch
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
