"""Création de la SparkSession (connectée au Master + MinIO via S3A) et petit chrono."""
import time
from pyspark.sql import SparkSession

def get_spark(app_name="SahlPay"):
    return (SparkSession.builder
        .appName(app_name)
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "jupyter")          # le Driver tourne dans le conteneur jupyter
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate())

def timed(label, fn):
    t0 = time.time(); r = fn(); dt = time.time() - t0
    print(f"[TEMPS] {label}: {dt:.2f} s"); return r, dt

HISTORY = "s3a://lake/bronze/history/transactions_history.jsonl"
MERCHANTS = "s3a://lake/bronze/ref/merchants.json"
