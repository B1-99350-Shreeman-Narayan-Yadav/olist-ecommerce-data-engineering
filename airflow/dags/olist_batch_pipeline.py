
from datetime import datetime, timezone

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


# ============================================================
# OLIST BATCH PIPELINE
# Purpose: Automate S3 ingestion and data quality checking
# ============================================================

with DAG(
    dag_id="olist_batch_pipeline",
    description="Olist S3 batch ingestion and data quality pipeline",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,          # Manual execution only
    catchup=False,
    tags=["olist", "batch", "s3"],
) as dag:

    # Task 1: Upload raw CSV files to AWS S3
    upload_to_s3 = BashOperator(
        task_id="upload_to_s3",
        bash_command="python /opt/olist/src/ingestion/s3_batch_upload.py",
    )

    # Task 2: Run data quality checks
    data_quality_check = BashOperator(
        task_id="data_quality_check",
        bash_command="python /opt/olist/src/data_quality_check.py",
    )

    # Execute data quality check after successful S3 upload
    upload_to_s3 >> data_quality_check
