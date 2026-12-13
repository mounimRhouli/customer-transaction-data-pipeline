import unittest
from contextlib import contextmanager
from unittest.mock import patch

from spark.transform import main


class FailureReportingTests(unittest.TestCase):
    def test_database_failure_does_not_mask_original_error(self):
        @contextmanager
        def snapshot(_):
            yield '/tmp/example.csv', 'checksum'

        with patch('spark.transform.record_run'), patch('spark.transform.input_snapshot', snapshot), \
             patch('spark.transform.record_checksum', side_effect=ValueError('original failure')), \
             patch('spark.transform.record_failure', side_effect=RuntimeError('database unavailable')):
            with self.assertLogs(level='ERROR'), self.assertRaisesRegex(ValueError, 'original failure'):
                main('input.csv')
