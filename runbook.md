# Pipeline Monitoring and Recovery Runbook

## Project
Automated Sales Data Pipeline using Airflow, Silo (S3-compatible object storage), PostgreSQL and Docker.

## 1. Airflow DAG Failure

- **Symptom:** DAG or task shows Failed.
- **Where to check:** Airflow UI → DAG → Grid → Failed task → Logs.
- **Possible causes:** Missing source file, invalid CSV data, database connection failure.
- **Fix:** Identify the exact exception in the task log.
- **Recovery:** Correct the issue and retry or clear the failed task.
- **Escalation:** Escalate persistent infrastructure failures to the respective support team.

## 2. Source File Not Found

- **Symptom:** `raw/sales.csv not found` or `NoSuchKey`.
- **Where to check:** Silo console and Airflow task logs.
- **Possible causes:** Missing object, incorrect bucket or object name, object-storage API visibility issue.
- **Fix:** Verify the object using the S3-compatible client.
- **Recovery:** Ensure the correct file is available in the raw bucket and retry.
- **Escalation:** Escalate persistent storage/API inconsistencies.

## 3. CSV Schema Validation Failure

- **Symptom:** Missing required CSV columns.
- **Where to check:** `load_to_postgres` task log.
- **Possible causes:** Incorrect column names or changed source schema.
- **Fix:** Compare CSV headers against the required columns:
  `order_id, customer, product, quantity, amount`.
- **Recovery:** Correct the CSV and retry.

## 4. PostgreSQL Load Failure

- **Symptom:** Data loading task fails.
- **Where to check:** Airflow task logs and PostgreSQL container logs.
- **Possible causes:** Invalid data types, database connectivity issues or constraint violations.
- **Fix:** Validate input data and database availability.
- **Recovery:** Correct the issue and retry the failed task.

## 5. Duplicate Data Prevention

- **Mechanism:** `ON CONFLICT (order_id) DO NOTHING`.
- **Expected behaviour:** Existing order IDs are not inserted again.
- **Verification:**
  `SELECT COUNT(*) FROM sales;`

## 6. Archive Failure

- **Symptom:** `archive_file` task fails.
- **Where to check:** Airflow task logs and Silo archive bucket.
- **Possible causes:** Storage connectivity or object-copy/removal failure.
- **Fix:** Verify bucket availability and permissions.
- **Recovery:** Resolve the issue and retry the archive task.

## 7. Pipeline Execution Logs

Run:

`SELECT run_id, dag_id, task_id, status, error_message, logged_at FROM pipeline_log ORDER BY id DESC;`

Use the Airflow run ID to trace task execution.

## 8. Docker Service Checks

Run:

`docker compose ps -a`

Inspect service logs:

`docker compose logs --tail=100 airflow-scheduler`

`docker compose logs --tail=100 minio`

## 9. Recovery Principle

1. Identify the failed task.
2. Read the complete error log.
3. Identify the root cause.
4. Correct the underlying issue.
5. Retry or clear the affected task.
6. Verify PostgreSQL records and archived files.
7. Confirm successful execution in `pipeline_log`.