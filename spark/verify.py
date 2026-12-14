"""Verify the published snapshot belongs to this Airflow run and reconciles."""
import os
import psycopg2
if __package__:
    from .settings import database_password, database_ssl_options
else:
    from settings import database_password, database_ssl_options


def main():
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                          user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, COALESCE(published_count, input_count) FROM pipeline_runs WHERE airflow_run_id=%s ORDER BY started_at DESC LIMIT 1", (os.environ['AIRFLOW_CTX_DAG_RUN_ID'],))
            run = cur.fetchone()
            if not run or run[0] != 'success':
                raise ValueError('No successful refresh for this Airflow run')
            cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM transactions")
            count, total = cur.fetchone()
            cur.execute("SELECT COALESCE(SUM(transaction_count), 0), COALESCE(SUM(total_amount), 0) FROM daily_metrics")
            daily_count, daily_total = cur.fetchone()
            if count != run[1] or count != daily_count or total != daily_total:
                raise ValueError('Published snapshot does not reconcile')
            print(f'Verified {count} transactions, total {total}', flush=True)


if __name__ == '__main__':
    main()
