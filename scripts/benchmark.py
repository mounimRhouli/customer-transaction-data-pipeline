"""Measure synthetic validation and local Spark transformations without database writes."""
import argparse
import json
import os
import sys
import tempfile
import threading
import time
import tracemalloc
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession
from scripts.generate_data import generate
from spark.transform import build_metrics, record_run
from spark.staging import publish_staged
from spark.validation import validate_csv


def require_disposable_database(confirmed):
    if not confirmed or os.getenv('PIPELINE_TEST_DATABASE') != '1' or not os.getenv('PIPELINE_DB_NAME', '').endswith('_test'):
        raise ValueError('JDBC benchmark requires --confirm-disposable-database, PIPELINE_TEST_DATABASE=1 and a database name ending in _test')


def benchmark(rows, seed, jdbc=False):
    tracemalloc.start()
    spark = None
    stop = threading.Event()
    sampler = None
    heap_samples = []
    try:
        with tempfile.TemporaryDirectory(prefix='pipeline-benchmark-') as directory:
            path = Path(directory) / 'transactions.csv'
            started = time.perf_counter()
            generate(path, rows, seed)
            generation = time.perf_counter() - started
            started = time.perf_counter()
            validate_csv(path)
            validation = time.perf_counter() - started
            started = time.perf_counter()
            spark = SparkSession.builder.master('local[2]').appName('PipelineBenchmark').config('spark.sql.shuffle.partitions', '8').getOrCreate()
            startup = time.perf_counter() - started
            def sample_heap():
                while not stop.wait(0.25):
                    try:
                        heap_samples.append(int(spark._jvm.java.lang.management.ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()))
                    except Exception:
                        return
            sampler = threading.Thread(target=sample_heap, daemon=True)
            sampler.start()
            started = time.perf_counter()
            count, customers, categories, transactions, daily = build_metrics(spark, str(path))
            outputs = {'customers': customers.count(), 'categories': categories.count(), 'days': daily.count()}
            transform = time.perf_counter() - started
            jdbc_seconds = None
            if jdbc:
                run_id = str(uuid.uuid4())
                record_run(run_id, str(path))
                started = time.perf_counter()
                publish_staged(transactions, count, run_id, 'snapshot', allow_snapshot_reset=True)
                jdbc_seconds = time.perf_counter() - started
            python_peak = tracemalloc.get_traced_memory()[1]
            return {'created_at_utc': datetime.now(timezone.utc).isoformat(), 'rows': count, 'seed': seed,
                    'seconds': {'generation': generation, 'python_validation': validation,
                                'spark_startup': startup, 'spark_validation_and_aggregation': transform,
                                'jdbc_stage_and_publish': jdbc_seconds},
                    'memory_bytes': {'python_tracemalloc_peak': python_peak,
                                     'jvm_heap_sampled_peak': max(heap_samples, default=None)},
                    'output_groups': outputs,
                    'scope': 'synthetic local compute' + (' and JDBC publication to disposable database' if jdbc else ' only; no database writes') + '; excludes Airflow scheduling; JVM heap sampled every 0.25 seconds'}
    finally:
        stop.set()
        if sampler:
            sampler.join(timeout=5)
        if spark:
            spark.stop()
        tracemalloc.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rows', type=int, default=10000)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--jdbc', action='store_true', help='Include JDBC publication to a disposable test database')
    parser.add_argument('--confirm-disposable-database', action='store_true', help='Confirm the test database may be replaced')
    args = parser.parse_args()
    if args.rows < 1:
        parser.error('--rows must be positive')
    if args.jdbc:
        try:
            require_disposable_database(args.confirm_disposable_database)
        except ValueError as exc:
            parser.error(str(exc))
    result = benchmark(args.rows, args.seed, args.jdbc)
    payload = json.dumps(result, indent=2)
    print(payload)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload + '\n', encoding='utf-8')
