# airflow/dags/prepare_infra_dag.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import boto3
import os

# Конфигурация из .env (Airflow автоматически подхватит, если добавить в docker-compose)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minio123")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minio123")
BUCKET_NAME = "docvqa"


def create_bucket_if_not_exists():
    """
    Проверяем наличие бакета docvqa в MinIO.
    Если нет — создаём.
    """
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    buckets = [b["Name"] for b in s3.list_buckets()["Buckets"]]

    if BUCKET_NAME not in buckets:
        s3.create_bucket(Bucket=BUCKET_NAME)
        print(f"✅ Bucket {BUCKET_NAME} created")
    else:
        print(f"ℹ️ Bucket {BUCKET_NAME} already exists")


with DAG(
    dag_id="prepare_infra",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,  # запускаем вручную
    catchup=False,
    tags=["infra", "minio"],
) as dag:

    create_bucket = PythonOperator(
        task_id="create_bucket_if_not_exists",
        python_callable=create_bucket_if_not_exists,
    )

    create_bucket
