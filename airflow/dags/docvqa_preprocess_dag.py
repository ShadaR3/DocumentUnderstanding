from __future__ import annotations
import os, math, json, traceback
from datetime import datetime, timedelta
import pandas as pd

import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

from pyspark.sql import SparkSession, functions as F, types as T

# ---- конфиг ----
BUCKET = Variable.get("DOCVQA_BUCKET", default_var="docvqa")

ANN_TRAIN = Variable.get("DOCVQA_ANN_TRAIN", default_var="raw/annotations/train.json")
ANN_VAL   = Variable.get("DOCVQA_ANN_VAL",   default_var="raw/annotations/val.json")
ANN_TEST  = Variable.get("DOCVQA_ANN_TEST",  default_var="raw/annotations/test.json")

IMAGES_PREFIX = Variable.get("DOCVQA_IMAGES_PREFIX", default_var="raw/images")
OCR_PREFIX    = Variable.get("DOCVQA_OCR_PREFIX",    default_var="raw/ocr")
PROC_PREFIX   = Variable.get("DOCVQA_PROC_PREFIX",   default_var="processed")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minio")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minio123")

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")

def _s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

def check_required():
    s3 = _s3()
    for key in [ANN_TRAIN, ANN_VAL, ANN_TEST]:
        s3.head_object(Bucket=BUCKET, Key=key)
    # хоть один OCR json
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=OCR_PREFIX+"/", MaxKeys=1)
    if "Contents" not in resp:
        raise RuntimeError(f"Нет OCR файлов в s3://{BUCKET}/{OCR_PREFIX}/")

def preprocess_v2():
    spark = (
        SparkSession.builder
        .appName("docvqa_preprocess_v2")
        .master("local[*]")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .config("spark.hadoop.fs.s3a.endpoint","http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access","true")
        .config("spark.hadoop.fs.s3a.impl","org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled","false")
        .config("spark.driver.memory","2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("INFO")

    # ---- схемы ----
    # аннотации (как в твоём куске): dataset_* в шапке, а вопросы внутри "data"
    item_schema = T.StructType([
        T.StructField("questionId", T.LongType()),
        T.StructField("question", T.StringType()),
        T.StructField("image", T.StringType()),  # "documents/<ucsf>_<page>.png"
        T.StructField("docId", T.LongType()),
        T.StructField("ucsf_document_id", T.StringType()),
        T.StructField("ucsf_document_page_no", T.StringType()),
        T.StructField("data_split", T.StringType()),
    ])
    ann_schema = T.StructType([
        T.StructField("dataset_name", T.StringType()),
        T.StructField("dataset_version", T.StringType()),
        T.StructField("dataset_split", T.StringType()),
        T.StructField("data", T.ArrayType(item_schema)),
    ])

    def read_ann(path_key: str, split_name: str):
        df = spark.read.json(f"s3a://{BUCKET}/{path_key}", schema=ann_schema)
        # раскроем "data"
        df2 = df.select(F.lit(split_name).alias("split"), F.explode("data").alias("item"))
        df2 = df2.select(
            "split",
            F.col("item.questionId").alias("qid"),
            F.col("item.question").alias("question"),
            F.col("item.image").alias("image"),
            F.col("item.docId").alias("doc_id"),
            F.col("item.ucsf_document_id").alias("ucsf_id"),
            F.col("item.ucsf_document_page_no").alias("page_str"),
        )
        # page как int, если возможно
        df2 = df2.withColumn("page", F.col("page_str").cast("int"))
        return df2

    ann_train = read_ann(ANN_TRAIN, "train")
    ann_val   = read_ann(ANN_VAL,   "val")
    ann_test  = read_ann(ANN_TEST,  "test")
    qa = ann_train.unionByName(ann_val).unionByName(ann_test)

    # ---- OCR (Azure-style): полигоны -> bbox [x0,y0,x1,y1] ----
    # формат: {"recognitionResults":[{"page":1,"width":1692,"height":2245,"lines":[{"boundingBox":[x1,y1,... x4,y4], "words":[...]}]}]}
    # Мы извлекаем слова с bbox по словам, если нет — по линии.
    ocr_schema = T.StructType([
        T.StructField("recognitionResults", T.ArrayType(
            T.StructType([
                T.StructField("page", T.IntegerType()),
                T.StructField("width", T.IntegerType()),
                T.StructField("height", T.IntegerType()),
                T.StructField("lines", T.ArrayType(
                    T.StructType([
                        T.StructField("boundingBox", T.ArrayType(T.FloatType())),
                        T.StructField("text", T.StringType()),
                        T.StructField("words", T.ArrayType(
                            T.StructType([
                                T.StructField("boundingBox", T.ArrayType(T.FloatType())),
                                T.StructField("text", T.StringType()),
                                T.StructField("confidence", T.StringType()),
                            ])
                        )),
                    ])
                ))
            ])
        ))
    ])

    # Читаем все OCR json
    ocr_raw = spark.read.json(f"s3a://{BUCKET}/{OCR_PREFIX}/*.json", schema=ocr_schema)

    # filename -> ucsf_id, page по имени файла "<ucsf>_<page>.json"
    # воспользуемся input_file_name()
    get_name = F.input_file_name()
    import re
    def parse_name(path: str):
        # .../ocr/ffbf0023_4.json
        m = re.search(r"/ocr/([^/]+)\.json$", path)
        if not m: 
            return None, None
        stem = m.group(1)  # ffbf0023_4
        m2 = re.match(r"(.+)_([0-9]+)$", stem)
        if not m2:
            return stem, None
        return m2.group(1), int(m2.group(2))
    parse_name_udf = F.udf(lambda p: parse_name(p)[0], T.StringType())
    parse_page_udf = F.udf(lambda p: parse_name(p)[1], T.IntegerType())

    ocr_exp = (
        ocr_raw
        .withColumn("path", get_name)
        .withColumn("ucsf_id", parse_name_udf(F.col("path")))
        .withColumn("page", parse_page_udf(F.col("path")))
        .withColumn("rr", F.explode("recognitionResults"))
    )

    # слово -> токен
    # если у слова нет bbox (бывает), берём bbox строки
    def poly_to_bbox(poly):
        # poly: [x1,y1,x2,y2,x3,y3,x4,y4]
        if not poly or len(poly) < 8:
            return None
        xs = poly[0::2]; ys = poly[1::2]
        return [float(min(xs)), float(min(ys)), float(max(xs)), float(max(ys))]

    poly_to_bbox_udf = F.udf(poly_to_bbox, T.ArrayType(T.FloatType()))

    ocr_tokens = (
        ocr_exp
        .withColumn("line", F.explode("rr.lines"))
        .withColumn("w", F.explode_outer("line.words"))
        .select(
            "ucsf_id","page",
            F.col("rr.width").alias("width"),
            F.col("rr.height").alias("height"),
            # слово
            F.col("w.text").alias("text"),
            F.col("w.confidence").alias("conf_str"),
            poly_to_bbox_udf(F.col("w.boundingBox")).alias("bbox_word"),
            # линия (fallback)
            poly_to_bbox_udf(F.col("line.boundingBox")).alias("bbox_line"),
        )
        .withColumn("conf",
            F.when(F.col("conf_str").isNull(), F.lit(None))
             .when(F.col("conf_str")=="Low", F.lit(0.3))
             .when(F.col("conf_str")=="Medium", F.lit(0.6))
             .when(F.col("conf_str")=="High", F.lit(0.9))
             .otherwise(F.lit(None))
        )
        .withColumn("bbox_abs",
            F.when(F.col("bbox_word").isNotNull(), F.col("bbox_word")).otherwise(F.col("bbox_line"))
        )
        .drop("bbox_word","bbox_line","conf_str")
        .dropna(subset=["bbox_abs","text","width","height"])
    )

    # нормализация в [0,1]
    def norm_bbox(b, w, h):
        x0,y0,x1,y1 = b
        return [x0/float(w), y0/float(h), x1/float(w), y1/float(h)]
    norm_bbox_udf = F.udf(norm_bbox, T.ArrayType(T.FloatType()))

    ocr_norm = (
        ocr_tokens
        .withColumn("bbox", norm_bbox_udf("bbox_abs", F.col("width").cast("float"), F.col("height").cast("float")))
        .drop("bbox_abs")
    )

    # токенам нужен стабильный индекс внутри страницы
    w = (
        ocr_norm
        .withColumn("tok_idx", F.row_number().over(
            F.Window.partitionBy("ucsf_id","page").orderBy(F.monotonically_increasing_id())
        ) - 1)
    )

    # сохраним токены
    ocr_out = f"s3a://{BUCKET}/{PROC_PREFIX}/ocr_tokens/"
    (w.select("ucsf_id","page","tok_idx","text","bbox","conf")
       .write.mode("overwrite").parquet(ocr_out))

    # layout-рёбра (как раньше — по близости центров)
    def build_edges(pdf: pd.DataFrame, thr: float = 0.05):
        edges = []
        cs = []
        for i, bbox in zip(pdf["tok_idx"].tolist(), pdf["bbox"].tolist()):
            if bbox is None: 
                continue
            cx = (bbox[0]+bbox[2])/2.0
            cy = (bbox[1]+bbox[3])/2.0
            cs.append((int(i), cx, cy))
        for i,cx,cy in cs:
            for j,cx2,cy2 in cs:
                if i==j: 
                    continue
                if (cx-cx2)**2 + (cy-cy2)**2 <= thr*thr:
                    edges.append({"src": i, "dst": j})
        return pd.DataFrame({"edges": [json.dumps(edges)]})

    schema_edges = T.StructType([T.StructField("edges", T.StringType())])

    @F.pandas_udf(schema_edges, functionType=F.PandasUDFType.GROUPED_MAP)
    def edges_udf(pdf: pd.DataFrame) -> pd.DataFrame:
        return build_edges(pdf)

    edges_df = (
        w.groupBy("ucsf_id","page").apply(edges_udf)
         .withColumn("edges", F.from_json("edges", T.ArrayType(T.StructType([
             T.StructField("src", T.IntegerType()),
             T.StructField("dst", T.IntegerType()),
         ]))))
    )
    graphs_out = f"s3a://{BUCKET}/{PROC_PREFIX}/page_graphs/"
    edges_df.write.mode("overwrite").parquet(graphs_out)

    # QA-таблица (объединяем все сплиты как есть)
    qa_out = f"s3a://{BUCKET}/{PROC_PREFIX}/qa/"
    (qa.write.mode("overwrite").parquet(qa_out))

    # MLflow (опц.)
    try:
        import mlflow
        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        mlflow.set_experiment("docvqa_preprocess_v2")
        with mlflow.start_run(run_name="pre_v2"):
            mlflow.log_param("qa_out", qa_out)
            mlflow.log_param("ocr_out", ocr_out)
            mlflow.log_param("graphs_out", graphs_out)
    except Exception as e:
        print(f"MLflow logging skipped: {e}")

    spark.stop()
    print("✅ preprocess_v2: готово")

default_args = {"owner":"docvqa","retries":1,"retry_delay": timedelta(minutes=2)}
with DAG(
    dag_id="docvqa_preprocess_v2",
    start_date=datetime(2025,1,1),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["docvqa","spark","ocr","splits"],
) as dag:

    t_check = PythonOperator(task_id="check_required", python_callable=check_required)
    t_proc  = PythonOperator(task_id="preprocess_v2", python_callable=preprocess_v2)

    t_check >> t_proc
