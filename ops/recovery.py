"""Inspect stale runs and explicitly clean terminal runs' old staging rows."""
import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from settings import database_password, database_ssl_options


def eligible(status, completed_at, now, min_age_hours):
    return status in ('success', 'failed') and completed_at is not None and completed_at <= now - timedelta(hours=min_age_hours)


def inspect(conn, stale_hours):
    with conn.cursor() as cur:
        cur.execute('''SELECT COALESCE(r.run_id, s.run_id), r.status, r.started_at, r.completed_at, COALESCE(s.rows, 0)
                       FROM pipeline_runs r FULL JOIN
                       (SELECT run_id, COUNT(*) AS rows FROM transaction_staging GROUP BY run_id) s USING (run_id)
                       WHERE s.run_id IS NOT NULL OR (r.status='running' AND r.started_at <= now() - (%s * interval '1 hour'))
                       ORDER BY r.started_at DESC NULLS LAST LIMIT 100''', (stale_hours,))
        return [dict(zip(('run_id', 'status', 'started_at', 'completed_at', 'staged_rows'), row)) for row in cur.fetchall()]


def cleanup(conn, run_id, min_age_hours, apply=False):
    with conn.cursor() as cur:
        cur.execute('SELECT pg_advisory_xact_lock(5938261)')
        cur.execute('SELECT status, completed_at FROM pipeline_runs WHERE run_id=%s FOR UPDATE', (run_id,))
        run = cur.fetchone()
        if not run or not eligible(run[0], run[1], datetime.now(timezone.utc), min_age_hours):
            raise ValueError('Cleanup requires an old completed success or failed run; running and unknown runs are protected')
        cur.execute('SELECT COUNT(*) FROM transaction_staging WHERE run_id=%s', (run_id,))
        count = cur.fetchone()[0]
        if apply:
            cur.execute('DELETE FROM transaction_staging WHERE run_id=%s', (run_id,))
        return {'run_id': run_id, 'rows': count, 'applied': apply}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stale-hours', type=int, default=24)
    parser.add_argument('--cleanup', metavar='RUN_ID', help='Review an eligible run for staging cleanup')
    parser.add_argument('--apply', action='store_true', help='Actually delete eligible staging rows')
    args = parser.parse_args()
    if args.stale_hours < 1 or (args.apply and not args.cleanup):
        parser.error('stale-hours must be positive and --apply requires --cleanup')
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                          user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as conn:
        result = cleanup(conn, args.cleanup, args.stale_hours, args.apply) if args.cleanup else inspect(conn, args.stale_hours)
    print(json.dumps(result, default=str))


if __name__ == '__main__':
    main()
