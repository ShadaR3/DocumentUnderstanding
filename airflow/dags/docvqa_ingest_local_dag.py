from __future__ import annotations
import os
import pathlib
from datetime import datetime, timedelta
import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

# --- параметры (можно ставить через Airflow Variables) ---
BUCKET = Variable.get("DOCVQA_BUCKET", default_var="docvqa")
LOCAL_DATA_ROOT = Variable.get(
    "DOCVQA_LOCAL_DATA_ROOT",
    default_var="/opt/airflow/local_data"  # можно замапить volume
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minio")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minio123")

def _s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

def _upload_dir(local_dir: str, s3_prefix: str):
    s3 = _s3()
    base = pathlib.Path(local_dir)
    if not base.exists():
        raise RuntimeError(f"Локальная папка не найдена: {local_dir}")
    count = 0
    for p in base.rglob("*"):
        if p.is_file():
            rel = p.relative_to(base).as_posix()
            key = f"{s3_prefix}/{rel}"
            s3.upload_file(str(p), BUCKET, key)
            count += 1
    print(f"✅ Загружено {count} файлов в s3://{BUCKET}/{s3_prefix}/")

def upload_annotations():
    _upload_dir(os.path.join(LOCAL_DATA_ROOT, "annotations"), "data/raw/annotations")

def upload_images():
    _upload_dir(os.path.join(LOCAL_DATA_ROOT, "images"), "data/raw/images")

def upload_ocr():
    _upload_dir(os.path.join(LOCAL_DATA_ROOT, "ocr"), "data/raw/ocr")

default_args = {"owner":"docvqa","retries":1,"retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="docvqa_ingest_local",
    start_date=datetime(2025,1,1),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["docvqa","ingest","minio"],
) as dag:

    t_ann = PythonOperator(task_id="upload_annotations", python_callable=upload_annotations)
    t_img = PythonOperator(task_id="upload_images", python_callable=upload_images)
    t_ocr = PythonOperator(task_id="upload_ocr", python_callable=upload_ocr)

    t_ann >> t_img >> t_ocr
