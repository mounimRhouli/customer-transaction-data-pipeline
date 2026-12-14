"""Partitioned JDBC staging followed by an atomic PostgreSQL publication."""
import json
import os
from urllib.parse import urlencode

import psycopg2
from pyspark.sql import functions as F
if __package__:
    from .settings import database_password, database_ssl_options
else:
    from settings import database_password, database_ssl_options


def connection():
    return psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                            user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options())


def clear_stage(run_id):
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute('DELETE FROM transaction_staging WHERE run_id=%s', (run_id,))


def publish_staged(transactions, expected_count, run_id, mode, allow_snapshot_reset=False):
    if mode not in ('snapshot', 'incremental'):
        raise ValueError('Load mode must be snapshot or incremental')
    host = os.environ['PIPELINE_DB_HOST']
    database = os.environ['PIPELINE_DB_NAME']
    port = int(os.getenv('PIPELINE_DB_PORT', '5432'))
    url = f'jdbc:postgresql://{host}:{port}/{database}?' + urlencode(database_ssl_options())
    clear_stage(run_id)
    try:
        (transactions.withColumn('run_id', F.lit(run_id)).select('run_id', 'transaction_id', 'customer_id', 'transaction_date', 'category', 'amount', 'version', 'operation')
            .write.format('jdbc').option('url', url).option('dbtable', 'transaction_staging')
            .option('driver', 'org.postgresql.Driver').option('user', os.environ['PIPELINE_DB_USER'])
            .option('password', database_password()).option('batchsize', '1000').mode('append').save())
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT pg_advisory_xact_lock(5938261)')
                cur.execute('SELECT COUNT(DISTINCT transaction_id) FROM transaction_staging WHERE run_id=%s', (run_id,))
                if cur.fetchone()[0] != expected_count:
                    raise ValueError('Staging count does not match the validated input')
                cur.execute('SELECT 1 FROM transaction_staging WHERE run_id=%s GROUP BY transaction_id HAVING COUNT(DISTINCT (customer_id, transaction_date, category, amount, version, operation)) > 1 LIMIT 1', (run_id,))
                if cur.fetchone():
                    raise ValueError('Conflicting staged values for a transaction ID')
                cur.execute("""SELECT 1 FROM transaction_staging WHERE run_id=%s AND
                    (operation NOT IN ('UPSERT','DELETE') OR (operation='UPSERT' AND
                    (customer_id IS NULL OR transaction_date IS NULL OR category IS NULL OR amount IS NULL OR amount < 0)) OR
                    (operation='DELETE' AND (customer_id IS NOT NULL OR transaction_date IS NOT NULL OR category IS NOT NULL OR amount IS NOT NULL)) OR
                    (%s='snapshot' AND (version <> 0 OR operation <> 'UPSERT')) OR
                    (%s='incremental' AND version < 1)) LIMIT 1""", (run_id, mode, mode))
                if cur.fetchone():
                    raise ValueError('Invalid staged operation or version')
                cur.execute("""CREATE TEMP TABLE incoming_changes ON COMMIT DROP AS
                    SELECT DISTINCT ON (transaction_id) transaction_id, customer_id, transaction_date, category, amount, version, operation,
                    jsonb_build_object('operation', operation, 'customer_id', customer_id, 'transaction_date', transaction_date,
                                       'category', category, 'amount', amount) AS payload
                    FROM transaction_staging WHERE run_id=%s ORDER BY transaction_id""", (run_id,))
                if mode == 'snapshot':
                    cur.execute('SELECT EXISTS (SELECT 1 FROM transaction_versions WHERE version > 0)')
                    if cur.fetchone()[0] and not allow_snapshot_reset:
                        raise ValueError('Snapshot would erase incremental version history; explicit reset approval is required')
                    cur.execute('TRUNCATE transactions, transaction_versions')
                cur.execute('''SELECT 1 FROM incoming_changes i JOIN transaction_versions v USING (transaction_id)
                    WHERE i.version = v.version AND i.payload <> v.payload LIMIT 1''')
                if cur.fetchone():
                    raise ValueError('Equal version has conflicting transaction payload')
                cur.execute('''CREATE TEMP TABLE applicable_changes ON COMMIT DROP AS
                    SELECT i.* FROM incoming_changes i LEFT JOIN transaction_versions v USING (transaction_id)
                    WHERE v.transaction_id IS NULL OR i.version > v.version''')
                cur.execute("DELETE FROM transactions t USING applicable_changes a WHERE t.transaction_id=a.transaction_id AND a.operation='DELETE'")
                cur.execute('''INSERT INTO transactions (transaction_id, customer_id, transaction_date, category, amount)
                    SELECT transaction_id, customer_id, transaction_date, category, amount
                    FROM applicable_changes WHERE operation='UPSERT'
                    ON CONFLICT (transaction_id) DO UPDATE SET customer_id=EXCLUDED.customer_id,
                    transaction_date=EXCLUDED.transaction_date, category=EXCLUDED.category, amount=EXCLUDED.amount''')
                cur.execute('''INSERT INTO transaction_versions (transaction_id, version, payload)
                    SELECT transaction_id, version, payload FROM applicable_changes
                    ON CONFLICT (transaction_id) DO UPDATE SET version=EXCLUDED.version, payload=EXCLUDED.payload''')
                cur.execute('TRUNCATE customer_metrics, category_metrics, daily_metrics')
                cur.execute('INSERT INTO customer_metrics SELECT customer_id, COUNT(*), SUM(amount), MAX(transaction_date) FROM transactions GROUP BY customer_id')
                cur.execute('INSERT INTO category_metrics SELECT category, COUNT(*), SUM(amount) FROM transactions GROUP BY category')
                cur.execute('INSERT INTO daily_metrics SELECT transaction_date, COUNT(*), SUM(amount), COUNT(DISTINCT customer_id) FROM transactions GROUP BY transaction_date')
                cur.execute('SELECT (SELECT COUNT(*) FROM transactions), (SELECT COALESCE(SUM(amount),0) FROM transactions), (SELECT COALESCE(SUM(total_amount),0) FROM customer_metrics), (SELECT COALESCE(SUM(total_amount),0) FROM category_metrics), (SELECT COALESCE(SUM(total_amount),0) FROM daily_metrics), (SELECT COALESCE(SUM(transaction_count),0) FROM daily_metrics)')
                published, total, customer_total, category_total, daily_total, daily_count = cur.fetchone()
                if not (total == customer_total == category_total == daily_total and daily_count == published):
                    raise ValueError('Published totals do not reconcile')
                report = json.dumps({'input_rows': expected_count, 'valid_rows': expected_count, 'invalid_rows': 0, 'errors': {}, 'examples': {}})
                cur.execute("UPDATE pipeline_runs SET status='success', completed_at=now(), input_count=%s, published_count=%s, published_total=%s, load_mode=%s, quality_report=%s::jsonb WHERE run_id=%s", (expected_count, published, total, mode, report, run_id))
                cur.execute('DELETE FROM transaction_staging WHERE run_id=%s', (run_id,))
    except Exception:
        try:
            clear_stage(run_id)
        except Exception:
            pass  # Preserve the original failure; abandoned staging requires operational cleanup.
        raise
