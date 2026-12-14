"""Resolve runtime database credentials without logging secret values."""
import os
from pathlib import Path


def database_password():
    path = os.environ.get('PIPELINE_DB_PASSWORD_FILE')
    if path:
        return Path(path).read_text(encoding='utf-8').rstrip('\r\n')
    return os.environ['PIPELINE_DB_PASSWORD']


def database_ssl_options():
    mode = os.environ.get('PIPELINE_DB_SSLMODE', 'prefer')
    if mode not in ('disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full'):
        raise ValueError('Unsupported PostgreSQL SSL mode')
    result = {'sslmode': mode}
    if os.environ.get('PIPELINE_DB_SSLROOTCERT'):
        result['sslrootcert'] = os.environ['PIPELINE_DB_SSLROOTCERT']
    return result
