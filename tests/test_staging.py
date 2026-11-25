import os
import unittest
from unittest.mock import MagicMock, call, patch

from spark.staging import publish_staged


class StagingFailureTests(unittest.TestCase):
    def test_partial_jdbc_failure_attempts_cleanup_and_preserves_error(self):
        frame = MagicMock()
        writer = frame.withColumn.return_value.select.return_value.write.format.return_value
        writer.option.return_value = writer
        writer.mode.return_value = writer
        writer.save.side_effect = RuntimeError('JDBC failed')
        env = {'PIPELINE_DB_HOST': 'db', 'PIPELINE_DB_NAME': 'test',
               'PIPELINE_DB_USER': 'test', 'PIPELINE_DB_PASSWORD': 'not-a-secret'}
        with patch.dict(os.environ, env, clear=True), patch('spark.staging.F.lit'), \
             patch('spark.staging.clear_stage', side_effect=[None, RuntimeError('cleanup failed')]) as cleanup:
            with self.assertRaisesRegex(RuntimeError, 'JDBC failed'):
                publish_staged(frame, 1, 'run-1', 'snapshot')
        self.assertEqual(cleanup.call_args_list, [call('run-1'), call('run-1')])
