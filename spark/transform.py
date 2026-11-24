"""Validate a complete transaction snapshot and atomically refresh analytics."""
import os
import sys

if __package__:
    from .validation import validate_csv
else:
    from validation import validate_csv

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F, types as T


def build_metrics(spark, path):
    import json
    print('Data quality:', json.dumps(validate_csv(path), sort_keys=True), flush=True)
    schema = T.StructType([T.StructField(name, T.StringType(), True) for name in
        ("transaction_id", "customer_id", "transaction_date", "category", "amount")])
    raw = spark.read.option("header", True).schema(schema).csv(path)
    cleaned = raw.select(
        F.trim("transaction_id").alias("transaction_id"),
        F.trim("customer_id").alias("customer_id"),
        F.to_date(F.col("transaction_date"), "yyyy-MM-dd").alias("transaction_date"),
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
    return count, customers, categories


def refresh_database(customers, categories, expected_count):
    # Collecting aggregates keeps the example simple; use staging/JDBC for large outputs.
    customer_rows = [tuple(row) for row in customers.collect()]
    category_rows = [tuple(row) for row in categories.collect()]
    with psycopg2.connect(host=os.environ["PIPELINE_DB_HOST"], dbname=os.environ["PIPELINE_DB_NAME"],
                          user=os.environ["PIPELINE_DB_USER"], password=os.environ["PIPELINE_DB_PASSWORD"]) as connection:
        with connection.cursor() as cursor:
            cursor.execute("TRUNCATE customer_metrics, category_metrics")
            execute_values(cursor, "INSERT INTO customer_metrics (customer_id, transaction_count, total_amount, last_transaction_date) VALUES %s", customer_rows)
            execute_values(cursor, "INSERT INTO category_metrics (category, transaction_count, total_amount) VALUES %s", category_rows)
            cursor.execute("SELECT (SELECT SUM(transaction_count) FROM customer_metrics), (SELECT SUM(transaction_count) FROM category_metrics)")
            customer_count, category_count = cursor.fetchone()
            if customer_count != expected_count or category_count != expected_count:
                raise ValueError("Output counts do not reconcile with input")


def main(path):
    spark = SparkSession.builder.appName("TransactionAnalytics").master("local[*]").getOrCreate()
    try:
        count, customers, categories = build_metrics(spark, path)
        refresh_database(customers, categories, count)
        print(f"Refreshed analytics for {count} transactions")
    finally:
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: transform.py <transactions.csv>")
    main(sys.argv[1])
