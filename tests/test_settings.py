import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from spark.settings import database_password, database_ssl_options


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

    def test_tls_configuration_is_validated(self):
        with patch.dict(os.environ, {'PIPELINE_DB_SSLMODE': 'verify-full', 'PIPELINE_DB_SSLROOTCERT': '/certs/ca.pem'}, clear=True):
            self.assertEqual(database_ssl_options(), {'sslmode': 'verify-full', 'sslrootcert': '/certs/ca.pem'})
        with patch.dict(os.environ, {'PIPELINE_DB_SSLMODE': 'invalid'}, clear=True):
            with self.assertRaises(ValueError):
                database_ssl_options()
