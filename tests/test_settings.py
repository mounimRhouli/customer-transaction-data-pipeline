import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from spark.settings import database_password


class SettingsTests(unittest.TestCase):
    def test_file_takes_precedence_and_strips_only_newline(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'password'
            path.write_text(' secret \n', encoding='utf-8')
            with patch.dict(os.environ, {'PIPELINE_DB_PASSWORD': 'fallback', 'PIPELINE_DB_PASSWORD_FILE': str(path)}):
                self.assertEqual(database_password(), ' secret ')

    def test_environment_fallback(self):
        with patch.dict(os.environ, {'PIPELINE_DB_PASSWORD': 'fallback'}, clear=True):
            self.assertEqual(database_password(), 'fallback')
