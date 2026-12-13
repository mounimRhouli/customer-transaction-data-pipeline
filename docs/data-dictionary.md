# Data dictionary

All values in the included dataset are synthetic; amounts have no assigned currency. Timestamps in run metadata are stored with time zones in PostgreSQL. Snapshot and incremental inputs are UTF-8 CSV files with headers in exactly the order shown.

## Input fields

| Field | Snapshot | Incremental | Meaning and validation |
| --- | --- | --- | --- |
| `transaction_id` | Required | Required | Nonempty unique identifier within a batch; leading/trailing whitespace is trimmed. |
| `customer_id` | Required | Required for UPSERT; empty for DELETE | Nonempty customer identifier, trimmed. |
| `transaction_date` | Required | Required for UPSERT; empty for DELETE | Valid calendar date in `yyyy-MM-dd` format. A late date is permitted. |
| `category` | Required | Required for UPSERT; empty for DELETE | Nonempty category, trimmed and case-sensitive. |
| `amount` | Required | Required for UPSERT; empty for DELETE | Nonnegative decimal with at most 16 integer and two fractional digits. |
| `version` | Omitted; treated as 0 | Required | Integer from 1 to 9223372036854775807, assigned by the source per transaction ID. |
| `operation` | Omitted; treated as UPSERT | Required | `UPSERT` or `DELETE`, case-insensitive. DELETE requires the four non-ID transaction fields to be empty. |

Example incremental input:

```csv
transaction_id,customer_id,transaction_date,category,amount,version,operation
T001,C001,2025-01-02,Books,35.00,2,UPSERT
T002,,,,,3,DELETE
```

An input cannot contain duplicate transaction IDs, including multiple versions of one ID. Empty files, missing or reordered headers, malformed CSV, wrong field counts, invalid fields, and duplicate IDs fail the entire batch. Parseable invalid rows are written as JSON Lines to `quarantine/<run_id>.jsonl`, with their original fields, physical starting line and error codes. Invalid headers and malformed partial CSV records may not be recoverable as rows. These files can contain sensitive data: protect the directory, decide retention and remove files only when appropriate. The directory is excluded from Git. File permissions depend on the host filesystem.

## Tables and measures

| Table | Grain | Fields and meaning |
| --- | --- | --- |
| `transactions` | One currently active transaction ID | `transaction_id`, `customer_id`, `transaction_date`, `category`, `amount`. |
| `transaction_versions` | One ID seen since the last full snapshot, including deleted IDs | `transaction_id`, highest source `version`, canonical JSON `payload` containing `operation` and transaction fields. A DELETE payload is a tombstone. |
| `transaction_staging` | One Spark JDBC write attempt for an input row | `run_id`, transaction fields, `version`, `operation`; duplicate identical rows may result from partition retries. Temporary leftovers may remain after an interrupted process. |
| `customer_metrics` | One active customer | `customer_id`, `transaction_count`, `total_amount`, `last_transaction_date`. |
| `category_metrics` | One active category | `category`, `transaction_count`, `total_amount`. |
| `daily_metrics` | One date with active transactions | `transaction_date`, `transaction_count`, `total_amount`, `unique_customers`. |
| `pipeline_runs` | One attempt | `run_id`, `airflow_run_id`, `started_at`, `completed_at`, `status`, `input_file`, `input_sha256`, `load_mode`, `input_count`, `published_count`, `published_total`, `quality_report`, `error_message`. |
| `schema_migrations` | One applied migration | `name`, `applied_at`. |

All counts count transactions, not orders or quantities. Customer and category totals are sums of active transaction amounts. The dashboard's average is total amount divided by transaction count (zero when no rows); category share is category amount divided by total amount (zero when total is zero). Monthly trends group active transactions by calendar month. Top customers rank by total amount with customer ID as a tie-breaker. Run comparisons use the two latest successful attempts with their recorded `published_count` and `published_total`; historical runs without a recorded total cannot be compared. A 50% or larger change in either count or amount triggers a warning; a change from zero to a nonzero value also triggers it.

## Version and deletion behavior

In incremental mode, a higher source version replaces the previous value; a lower version is ignored. An equal version with the same canonical payload is an idempotent replay; an equal version with a different payload fails the batch. A DELETE removes the active row while retaining the highest version as a tombstone, preventing an older UPSERT from restoring it. A higher-version UPSERT can restore it. Producers must use a consistent, monotonic per-ID versioning scheme. The system does not infer versions from transaction dates, discover files automatically, or maintain a source watermark.

Snapshot mode completely replaces the active dataset and **resets the version ledger and tombstones**: input IDs start again at version 0 and omitted IDs lose their version history. Once any incremental version exists, the pipeline rejects a snapshot unless `PIPELINE_ALLOW_SNAPSHOT_RESET=true` is explicitly set. Only use that override when the reset is intended and coordinated with the incremental source; otherwise an old change can subsequently be treated as new. All results are published in one PostgreSQL transaction under a publication lock.
