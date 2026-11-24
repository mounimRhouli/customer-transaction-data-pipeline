"""Resolve runtime database credentials without logging secret values."""
import os
from pathlib import Path


def database_password():
    path = os.environ.get('PIPELINE_DB_PASSWORD_FILE')
    if path:
        return Path(path).read_text(encoding='utf-8').rstrip('\r\n')
    return os.environ['PIPELINE_DB_PASSWORD']
