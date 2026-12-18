"""Utilitaires communs (Parties 1 à 6) : SparkSession, schémas, chemins du data lake."""
import os, time
from pyspark.sql import SparkSession
from pyspark.sql.types import *

LAKE = os.environ.get("LAKE", "s3a://lake")
MASTER = os.environ.get("MASTER", "spark://spark-master:7077")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")

BASE_PKGS = ["org.apache.hadoop:hadoop-aws:3.3.4", "com.amazonaws:aws-java-sdk-bundle:1.12.262"]
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
DELTA_PKG = "io.delta:delta-spark_2.12:3.2.0"
GRAPHFRAMES_PKG = "io.graphframes:graphframes-spark3_2.12:0.10.1"

HISTORY = f"{LAKE}/bronze/history/transactions_history.jsonl"
MERCHANTS = f"{LAKE}/bronze/ref/merchants.json"

tx_schema = StructType([
    StructField("tx_id", StringType()), StructField("type", StringType()),
    StructField("payer_wallet", StringType()), StructField("payee_id", StringType()),
    StructField("device_id", StringType()), StructField("city", StringType()),
    StructField("channel", StringType()), StructField("status", StringType()),
    StructField("amount_mad", DoubleType()), StructField("event_time", StringType()),
])
# !! ADAPTER aux champs réels de merchants.json si besoin
m_schema = StructType([
    StructField("merchant_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("category", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])

def get_spark(app_name="SahlPay", extra=(), delta=False):
    b = (SparkSession.builder.appName(app_name).master(MASTER)
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    if MASTER.startswith("spark://"):
        b = b.config("spark.driver.host", "jupyter")      # le Driver tourne dans le conteneur jupyter
    if not os.environ.get("NO_PACKAGES"):
        b = b.config("spark.jars.packages", ",".join(BASE_PKGS + list(extra) + ([DELTA_PKG] if delta else [])))
    if delta and not os.environ.get("NO_PACKAGES"):
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return b.getOrCreate()

def timed(label, fn):
    t0 = time.time(); r = fn(); dt = time.time() - t0
    print(f"[TEMPS] {label}: {dt:.2f} s"); return r, dt
