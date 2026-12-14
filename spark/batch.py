"""Process new local incremental CSV batches in deterministic filename order."""
import os
from pathlib import Path
import sys

import psycopg2
if __package__:
    from .settings import database_password, database_ssl_options
    from .snapshot import input_snapshot
    from .transform import main as process
else:
    from settings import database_password, database_ssl_options
    from snapshot import input_snapshot
    from transform import main as process


def batch_files(directory):
    path = Path(directory)
    if not path.is_dir():
        raise ValueError('Input batch directory does not exist')
    return sorted((p for p in path.iterdir() if p.is_file() and not p.is_symlink() and p.suffix.lower() == '.csv'), key=lambda p: p.name)


def already_processed(cursor, checksum):
    cursor.execute("""SELECT EXISTS (SELECT 1 FROM pipeline_runs WHERE status='success' AND load_mode='incremental'
        AND input_sha256=%s AND started_at > COALESCE((SELECT MAX(completed_at) FROM pipeline_runs
        WHERE status='success' AND load_mode='snapshot'), '-infinity'::timestamptz))""", (checksum,))
    return cursor.fetchone()[0]


def main(directory):
    if os.getenv('PIPELINE_LOAD_MODE', 'snapshot') != 'incremental':
        raise ValueError('Batch directory requires incremental mode')
    maximum = int(os.getenv('PIPELINE_MAX_BATCHES', '10'))
    if maximum < 1:
        raise ValueError('PIPELINE_MAX_BATCHES must be positive')
    conn = psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                            user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options())
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            cursor.execute('SELECT pg_try_advisory_lock(5938262)')
            if not cursor.fetchone()[0]:
                raise RuntimeError('Another inbox processor is active')
            count = 0
            for path in batch_files(directory):
                with input_snapshot(path) as (snapshot, checksum):
                    if already_processed(cursor, checksum):
                        continue
                    process(snapshot, source_label=str(path))
                    count += 1
                    if count >= maximum:
                        break
            print(f'Processed {count} new batches', flush=True)
            return 0 if count else 99
    finally:
        conn.close()


if __name__ == '__main__':
    raise SystemExit(main(os.environ['PIPELINE_INPUT_DIR']))
