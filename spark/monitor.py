"""Read-only run monitoring; exit nonzero for failures or stale runs."""
import json
import os
from datetime import datetime, timezone

import psycopg2
if __package__:
    from .settings import database_password, database_ssl_options
else:
    from settings import database_password, database_ssl_options


def assess_runs(runs, now, stale_minutes, last_success=None, max_success_age_hours=None):
    stale = [run['run_id'] for run in runs if run['status'] == 'running'
             and (now - run['started_at']).total_seconds() >= stale_minutes * 60]
    latest = runs[0] if runs else None
    freshness_alert = max_success_age_hours is not None and (last_success is None or
        (now - last_success).total_seconds() >= max_success_age_hours * 3600)
    healthy = bool(latest) and latest['status'] != 'failed' and not stale and not freshness_alert
    return {'healthy': healthy, 'latest_status': latest['status'] if latest else 'no_runs',
            'stale_run_ids': stale, 'freshness_alert': freshness_alert}


def main():
    threshold = int(os.getenv('PIPELINE_STALE_MINUTES', '60'))
    if threshold < 1:
        raise ValueError('PIPELINE_STALE_MINUTES must be positive')
    max_age = int(os.getenv('PIPELINE_MAX_SUCCESS_AGE_HOURS', '0'))
    if max_age < 0:
        raise ValueError('PIPELINE_MAX_SUCCESS_AGE_HOURS must be nonnegative')
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                          user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT run_id, status, started_at FROM pipeline_runs WHERE status = 'running' OR run_id = (SELECT run_id FROM pipeline_runs ORDER BY started_at DESC, run_id DESC LIMIT 1) ORDER BY started_at DESC, run_id DESC")
            runs = [dict(zip(('run_id', 'status', 'started_at'), row)) for row in cur.fetchall()]
            cur.execute("SELECT MAX(completed_at) FROM pipeline_runs WHERE status = 'success'")
            last_success = cur.fetchone()[0]
    result = assess_runs(runs, datetime.now(timezone.utc), threshold, last_success, max_age or None)
    print(json.dumps(result))
    return 0 if result['healthy'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
