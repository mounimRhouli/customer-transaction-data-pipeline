"""Validate a complete transaction snapshot and atomically refresh analytics."""
import os
import sys
import json
import uuid

if __package__:
    from .validation import validate_csv
    from .snapshot import input_snapshot
else:
    from validation import validate_csv
    from snapshot import input_snapshot

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F, types as T


def build_metrics(spark, path):
    print('Data quality:', json.dumps(validate_csv(path), sort_keys=True), flush=True)
    schema = T.StructType([T.StructField(name, T.StringType(), True) for name in
        ("transaction_id", "customer_id", "transaction_date", "category", "amount")])
    raw = spark.read.option("header", True).option("multiLine", True).option("mode", "FAILFAST").schema(schema).csv(path)
    cleaned = raw.select(
        F.trim("transaction_id").alias("transaction_id"),
        F.trim("customer_id").alias("customer_id"),
        F.to_date(F.trim("transaction_date"), "yyyy-MM-dd").alias("transaction_date"),
        F.trim("category").alias("category"),
        F.col("amount").cast("decimal(18,2)").alias("amount"),
    )
    invalid = (F.col("transaction_id").isNull() | (F.col("transaction_id") == "") |
        F.col("customer_id").isNull() | (F.col("customer_id") == "") |
        F.col("category").isNull() | (F.col("category") == "") |
        F.col("transaction_date").isNull() | F.col("amount").isNull() | (F.col("amount") < 0))
    count = cleaned.count()
    if count == 0 or cleaned.filter(invalid).limit(1).count():
        raise ValueError("Input is empty or contains invalid transactions")
    if cleaned.groupBy("transaction_id").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Duplicate transaction IDs found")
    customers = cleaned.groupBy("customer_id").agg(
        F.count("*").alias("transaction_count"), F.sum("amount").alias("total_amount"),
        F.max("transaction_date").alias("last_transaction_date"))
    categories = cleaned.groupBy("category").agg(
        F.count("*").alias("transaction_count"), F.sum("amount").alias("total_amount"))
    daily = cleaned.groupBy("transaction_date").agg(
        F.count("*").alias("transaction_count"), F.sum("amount").alias("total_amount"),
        F.countDistinct("customer_id").alias("unique_customers"))
    return count, customers, categories, cleaned, daily


def refresh_database(customers, categories, expected_count, transactions=None, daily=None, run_id=None, mode='snapshot'):
    # This local demo collects the snapshot; use distributed staging for large inputs.
    if mode not in ('snapshot', 'incremental') or transactions is None:
        raise ValueError('Expected snapshot or incremental mode and transaction data')
    transaction_rows = [tuple(row) for row in transactions.collect()]
    with psycopg2.connect(host=os.environ["PIPELINE_DB_HOST"], dbname=os.environ["PIPELINE_DB_NAME"],
                          user=os.environ["PIPELINE_DB_USER"], password=os.environ["PIPELINE_DB_PASSWORD"]) as connection:
        with connection.cursor() as cursor:
            cursor.execute('SELECT pg_advisory_xact_lock(5938261)')
            if len(transaction_rows) != expected_count:
                raise ValueError('Input row count changed during processing')
            if mode == 'snapshot':
                cursor.execute('TRUNCATE transactions')
            execute_values(cursor, """INSERT INTO transactions (transaction_id, customer_id, transaction_date, category, amount) VALUES %s
                ON CONFLICT (transaction_id) DO UPDATE SET customer_id=EXCLUDED.customer_id, transaction_date=EXCLUDED.transaction_date,
                category=EXCLUDED.category, amount=EXCLUDED.amount""", transaction_rows)
            cursor.execute('TRUNCATE customer_metrics, category_metrics, daily_metrics')
            cursor.execute('INSERT INTO customer_metrics SELECT customer_id, COUNT(*), SUM(amount), MAX(transaction_date) FROM transactions GROUP BY customer_id')
            cursor.execute('INSERT INTO category_metrics SELECT category, COUNT(*), SUM(amount) FROM transactions GROUP BY category')
            cursor.execute('INSERT INTO daily_metrics SELECT transaction_date, COUNT(*), SUM(amount), COUNT(DISTINCT customer_id) FROM transactions GROUP BY transaction_date')
            cursor.execute("SELECT (SELECT COUNT(*) FROM transactions), (SELECT SUM(amount) FROM transactions), (SELECT SUM(total_amount) FROM customer_metrics), (SELECT SUM(total_amount) FROM category_metrics), (SELECT SUM(total_amount) FROM daily_metrics), (SELECT SUM(transaction_count) FROM daily_metrics)")
            published_count, raw_total, customer_total, category_total, daily_total, daily_count = cursor.fetchone()
            if not (raw_total == customer_total == category_total == daily_total and daily_count == published_count):
                raise ValueError('Published totals do not reconcile')
            if run_id:
                cursor.execute("UPDATE pipeline_runs SET status='success', completed_at=now(), input_count=%s, published_count=%s, load_mode=%s, quality_report=%s::jsonb WHERE run_id=%s", (expected_count, published_count, mode, json.dumps({'input_rows': expected_count, 'valid_rows': expected_count, 'invalid_rows': 0, 'errors': {}}), run_id))


def record_run(run_id, path):
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'], user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as connection:
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO pipeline_runs (run_id, airflow_run_id, status, input_file) VALUES (%s, %s, 'running', %s)", (run_id, os.environ.get('AIRFLOW_CTX_DAG_RUN_ID'), path))


def record_failure(run_id, exc):
    report = getattr(exc, 'report', None)
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'], user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as connection:
        with connection.cursor() as cursor:
            cursor.execute("UPDATE pipeline_runs SET status='failed', completed_at=now(), input_count=%s, quality_report=%s::jsonb, error_message=%s WHERE run_id=%s", (report.get('input_rows') if report else None, json.dumps(report) if report else None, str(exc)[:2000], run_id))


def record_checksum(run_id, checksum):
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'], user=os.environ['PIPELINE_DB_USER'], password=os.environ['PIPELINE_DB_PASSWORD']) as connection:
        with connection.cursor() as cursor:
            cursor.execute('UPDATE pipeline_runs SET input_sha256=%s WHERE run_id=%s', (checksum, run_id))


def main(path):
    run_id = str(uuid.uuid4())
    record_run(run_id, path)
    spark = None
    try:
        with input_snapshot(path) as (snapshot_path, checksum):
            record_checksum(run_id, checksum)
            spark = SparkSession.builder.appName("TransactionAnalytics").master("local[2]").config("spark.sql.shuffle.partitions", "8").getOrCreate()
            count, customers, categories, transactions, daily = build_metrics(spark, snapshot_path)
            refresh_database(customers, categories, count, transactions, daily, run_id, os.getenv('PIPELINE_LOAD_MODE', 'snapshot'))
            print(f"Run {run_id}: refreshed analytics for {count} transactions; SHA-256 {checksum}")
    except Exception as exc:
        record_failure(run_id, exc)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: transform.py <transactions.csv>")
    main(sys.argv[1])
