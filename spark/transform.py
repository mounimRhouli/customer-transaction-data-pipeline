"""Validate a complete transaction snapshot and atomically refresh analytics."""
import os
import sys
import json
import logging
import uuid

if __package__:
    from .validation import validate_csv
    from .snapshot import input_snapshot
    from .staging import publish_staged
    from .settings import database_password, database_ssl_options
    from .quarantine import QuarantineWriter
else:
    from validation import validate_csv
    from snapshot import input_snapshot
    from staging import publish_staged
    from settings import database_password, database_ssl_options
    from quarantine import QuarantineWriter

import psycopg2
from pyspark.sql import SparkSession, functions as F, types as T


def build_metrics(spark, path, reject_callback=None, mode='snapshot'):
    print('Data quality:', json.dumps(validate_csv(path, reject_callback, mode), sort_keys=True), flush=True)
    names = ["transaction_id", "customer_id", "transaction_date", "category", "amount"]
    if mode == 'incremental':
        names += ['version', 'operation']
    schema = T.StructType([T.StructField(name, T.StringType(), True) for name in
        names])
    raw = spark.read.option("header", True).option("multiLine", True).option("mode", "FAILFAST").schema(schema).csv(path)
    cleaned = raw.select(
        F.trim("transaction_id").alias("transaction_id"),
        F.trim("customer_id").alias("customer_id"),
        F.to_date(F.trim("transaction_date"), "yyyy-MM-dd").alias("transaction_date"),
        F.trim("category").alias("category"),
        F.col("amount").cast("decimal(18,2)").alias("amount"),
        (F.col('version').cast('long') if mode == 'incremental' else F.lit(0).cast('long')).alias('version'),
        (F.upper(F.trim('operation')) if mode == 'incremental' else F.lit('UPSERT')).alias('operation'),
    )
    invalid = (F.col("transaction_id").isNull() | (F.col("transaction_id") == "") |
        F.col('version').isNull() | F.col('operation').isNull() |
        ((F.col('operation') == 'UPSERT') & (F.col("customer_id").isNull() | (F.col("customer_id") == "") |
        F.col("category").isNull() | (F.col("category") == "") |
        F.col("transaction_date").isNull() | F.col("amount").isNull() | (F.col("amount") < 0))))
    count = cleaned.count()
    if count == 0 or cleaned.filter(invalid).limit(1).count():
        raise ValueError("Input is empty or contains invalid transactions")
    if cleaned.groupBy("transaction_id").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Duplicate transaction IDs found")
    active = cleaned.filter(F.col('operation') == 'UPSERT')
    customers = active.groupBy("customer_id").agg(
        F.count("*").alias("transaction_count"), F.sum("amount").alias("total_amount"),
        F.max("transaction_date").alias("last_transaction_date"))
    categories = active.groupBy("category").agg(
        F.count("*").alias("transaction_count"), F.sum("amount").alias("total_amount"))
    daily = active.groupBy("transaction_date").agg(
        F.count("*").alias("transaction_count"), F.sum("amount").alias("total_amount"),
        F.countDistinct("customer_id").alias("unique_customers"))
    return count, customers, categories, cleaned, daily


def record_run(run_id, path, mode='snapshot'):
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'], user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as connection:
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO pipeline_runs (run_id, airflow_run_id, status, input_file, load_mode) VALUES (%s, %s, 'running', %s, %s)", (run_id, os.environ.get('AIRFLOW_CTX_DAG_RUN_ID'), path, mode))


def record_failure(run_id, exc):
    report = getattr(exc, 'report', None)
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'], user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as connection:
        with connection.cursor() as cursor:
            cursor.execute("UPDATE pipeline_runs SET status='failed', completed_at=now(), input_count=%s, quality_report=%s::jsonb, error_message=%s WHERE run_id=%s", (report.get('input_rows') if report else None, json.dumps(report) if report else None, str(exc)[:2000], run_id))


def record_checksum(run_id, checksum):
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'], user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as connection:
        with connection.cursor() as cursor:
            cursor.execute('UPDATE pipeline_runs SET input_sha256=%s WHERE run_id=%s', (checksum, run_id))


def main(path, source_label=None):
    run_id = str(uuid.uuid4())
    mode = os.getenv('PIPELINE_LOAD_MODE', 'snapshot')
    if mode not in ('snapshot', 'incremental'):
        raise ValueError('PIPELINE_LOAD_MODE must be snapshot or incremental')
    record_run(run_id, source_label or path, mode)
    spark = None
    try:
        with input_snapshot(path) as (snapshot_path, checksum):
            record_checksum(run_id, checksum)
            spark = SparkSession.builder.appName("TransactionAnalytics").master("local[2]").config("spark.sql.shuffle.partitions", "8").getOrCreate()
            with QuarantineWriter(os.getenv('PIPELINE_QUARANTINE_DIR', '/opt/pipeline/quarantine'), run_id) as quarantine:
                count, customers, categories, transactions, daily = build_metrics(spark, snapshot_path, quarantine.write, mode)
            allow_reset = os.getenv('PIPELINE_ALLOW_SNAPSHOT_RESET', 'false').lower() == 'true'
            publish_staged(transactions, count, run_id, mode, allow_snapshot_reset=allow_reset)
            print(f"Run {run_id}: refreshed analytics for {count} transactions; SHA-256 {checksum}")
    except Exception as exc:
        try:
            record_failure(run_id, exc)
        except Exception:
            logging.exception('Unable to record failure for run %s; preserving original error', run_id)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: transform.py <transactions.csv>")
    main(sys.argv[1])
