import os
import unittest
from unittest.mock import patch
from scripts.benchmark import require_disposable_database


class BenchmarkTests(unittest.TestCase):
    def test_jdbc_requires_all_disposable_database_guards(self):
        with patch.dict(os.environ, {'PIPELINE_TEST_DATABASE': '1', 'PIPELINE_DB_NAME': 'analytics_test'}, clear=True):
            require_disposable_database(True)
            with self.assertRaises(ValueError):
                require_disposable_database(False)
        with patch.dict(os.environ, {'PIPELINE_TEST_DATABASE': '1', 'PIPELINE_DB_NAME': 'analytics'}, clear=True):
            with self.assertRaises(ValueError):
                require_disposable_database(True)
