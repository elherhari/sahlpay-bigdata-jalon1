"""PARTIE 5 : pipeline de production Spark-Kafka -> Silver (Parquet) -> Gold (Delta Lake).
Usage : python3 scripts/part5_pipeline.py [durée_en_secondes=900]
Arrêter / relancer le script pour la démonstration de reprise (offsets + checkpoints)."""
import os, sys, threading, time
from pyspark.sql import functions as F
from common import *

DURATION = int(sys.argv[1]) if len(sys.argv) > 1 else 900
SINK = os.environ.get("SINK_FORMAT", "delta")           # "parquet" uniquement pour les tests locaux
spark = get_spark("SahlPay-Part5-Pipeline", extra=[KAFKA_PKG], delta=True)
spark.sparkContext.setLogLevel("WARN")

def source():
    d = os.environ.get("SOURCE_DIR")                      # test local sans Kafka
    if d:
        return spark.readStream.schema(tx_schema).json(d)
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", "transactions").option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 3000).option("failOnDataLoss", "true").load())
    return raw.select(F.from_json(F.col("value").cast("string"), tx_schema).alias("d"), F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset")).select("d.*", "kafka_partition", "kafka_offset")

parsed = (source().withColumn("event_time", F.to_timestamp("event_time")).filter(F.col("tx_id").isNotNull() & F.col("status").isNotNull() & F.col("event_time").isNotNull()))

# 1) nettoyage et dédoublonnage : dropDuplicates(tx_id, status) + watermark
#    NB : event_time n'étant pas dans la clé, l'état de dédoublonnage n'est pas purgé par le watermark
#    (acceptable ici ; alternative Spark 3.5 : dropDuplicatesWithinWatermark).
cleaned = parsed.withWatermark("event_time", "10 minutes").dropDuplicates(["tx_id", "status"])

# 2) enrichissement : jointure stream-static avec merchants + amount_band (version native, sans UDF)
merchants = (spark.read.schema(m_schema).option("multiLine", True).json(MERCHANTS)
             .select(F.col("merchant_id"), F.col("name").alias("merchant_name"),
                     F.col("category").alias("merchant_category"), F.col("city").alias("merchant_city")))
band = (F.when(F.col("amount_mad") < 50, "micro").when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve"))
enriched = (cleaned.join(merchants, cleaned.payee_id == merchants.merchant_id, "left").drop("merchant_id")
            .withColumn("amount_band", band).withColumn("date", F.to_date("event_time")))

def ck(n): return f"{LAKE}/checkpoints/p5_{n}"
queries = []

# 3) sink Silver : Parquet partitionné par city et date
queries.append(enriched.writeStream.queryName("silver").format("parquet").outputMode("append")
    .partitionBy("city", "date").option("path", f"{LAKE}/silver/transactions_clean/")
    .option("checkpointLocation", ck("silver")).trigger(processingTime="30 seconds").start())

# Optional Silver-only execution
if os.environ.get("PIPELINE_MODE") == "silver_only":
    print("[INFO] SILVER ONLY MODE", flush=True)
    try:
        queries[0].processAllAvailable()
        print("========== SILVER PROGRESS ==========", flush=True)
        for p in queries[0].recentProgress:
            print(p, flush=True)
        print("[INFO] SILVER PROCESSING COMPLETED", flush=True)
    finally:
        queries[0].stop()
        spark.stop()
    sys.exit(0)

# Gold reads validated Silver data as an independent stream
silver_path = f"{LAKE}/silver/transactions_clean/"
silver_schema = spark.read.parquet(silver_path).schema

gold_source = (
    spark.readStream
    .schema(silver_schema)
    .parquet(silver_path)
    .withWatermark("event_time", "10 minutes")
)

def to_gold(df, name, path):
    return (df.writeStream.queryName(name).format(SINK).outputMode("append")
            .option("path", path).option("checkpointLocation", ck(name))
            .trigger(processingTime="30 seconds").start())

# 4a) fenêtre TUMBLING 10 min par ville : nombre de transactions et montant total -> Gold (Delta Lake)
tumbling = (gold_source.filter(F.col("status") == "COMPLETED").groupBy(F.window("event_time", "10 minutes"), "city")
            .agg(F.count("*").alias("n_tx"), F.round(F.sum("amount_mad"), 2).alias("total_mad"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "city", "n_tx", "total_mad"))
queries.append(to_gold(tumbling, "kpi_city_10min", f"{LAKE}/gold/kpi_city_10min/"))

# 4b) fenêtre SLIDING 10 min glissant toutes les 5 min : taux de rejet = REJECTED / total
sliding = (gold_source.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
           .agg(F.count("*").alias("n_events"),
                F.round(F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)) / F.count("*"), 4).alias("reject_rate"))
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                   "city", "n_events", "reject_rate"))
queries.append(to_gold(sliding, "kpi_reject_rate_sliding", f"{LAKE}/gold/kpi_reject_rate_sliding/"))

# 4c) fenêtre SESSION (inactivité 5 min) par device_id : durée de session et nombre de transactions
sessions = (gold_source.groupBy("device_id", F.session_window("event_time", "5 minutes"))
            .agg(F.count("*").alias("n_tx"), F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"))
            .select("device_id", F.col("session_window.start").alias("session_start"),
                    F.col("session_window.end").alias("session_end"), "n_tx",
                    (F.unix_timestamp("last_event") - F.unix_timestamp("first_event")).alias("duration_s")))
queries.append(to_gold(sessions, "kpi_sessions_device", f"{LAKE}/gold/kpi_sessions_device/"))

def monitor():
    while any(q.isActive for q in queries):
        time.sleep(30)
        for q in queries:
            p = q.lastProgress
            if p:
                drop = sum(o.get("numRowsDroppedByWatermark", 0) for o in p.get("stateOperators", []))
                print(f"[PROGRESS] {q.name}: batch={p['batchId']} lignes={p['numInputRows']} "
                      f"watermark={(p.get('eventTime') or {}).get('watermark')} ignorées_par_watermark={drop}", flush=True)
threading.Thread(target=monitor, daemon=True).start()

spark.streams.awaitAnyTermination(DURATION)
for q in queries: q.stop()
print("[INFO] Requêtes arrêtées ; checkpoints conservés dans", f"{LAKE}/checkpoints/")
spark.stop()
