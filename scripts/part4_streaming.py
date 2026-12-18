"""PARTIE 4 : Structured Streaming depuis Kafka.
Lancer d'abord le producteur (autre terminal) :  python3 producer_test.py --mode kafka --rate 20
Usage : python3 scripts/part4_streaming.py [durée_en_secondes=240]"""
import os, sys, threading, time
from pyspark.sql import functions as F
from common import *

DURATION = int(sys.argv[1]) if len(sys.argv) > 1 else 240
spark = get_spark("SahlPay-Part4-Streaming", extra=[KAFKA_PKG])
spark.sparkContext.setLogLevel("WARN")

# 1) lecture du topic Kafka (table "infinie" : chaque message = une nouvelle ligne)
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", "transactions")
       .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 3000)
       .option("failOnDataLoss", "false").load())

# 2) value (binaire) -> colonnes typées avec from_json et le schéma de la Partie 3
base = (raw.select(F.from_json(F.col("value").cast("string"), tx_schema).alias("d"),
                   F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"))
           .select("d.*", "kafka_partition", "kafka_offset"))
parsed = base.withColumn("event_time", F.to_timestamp("event_time"))

def ck(name): return f"{LAKE}/checkpoints/p4_{name}"
queries = []

# 3) sink console, mode append : le flux brut
queries.append(parsed.select("tx_id", "type", "city", "status", "amount_mad", "event_time")
    .writeStream.queryName("console_raw").format("console").outputMode("append")
    .option("numRows", 5).option("truncate", False).option("checkpointLocation", ck("console"))
    .trigger(processingTime="10 seconds").start())

# 4) en parallèle : flux brut en JSON dans la couche Bronze (checkpoint dédié)
queries.append(base.writeStream.queryName("bronze_raw").format("json").outputMode("append")
    .option("path", f"{LAKE}/bronze/transactions_raw/").option("checkpointLocation", ck("bronze"))
    .trigger(processingTime="30 seconds").start())

# 5) nombre de transactions par ville et par statut, console, mode complete
queries.append(parsed.groupBy("city", "status").count().orderBy("city", "status")
    .writeStream.queryName("count_city_status").format("console").outputMode("complete")
    .option("numRows", 40).option("checkpointLocation", ck("count")).trigger(processingTime="20 seconds").start())

# 6) watermark 10 min + fenêtre 10 min par ville, mode update.
#    Un événement en retard de 15 min arrive APRES que le watermark (max(event_time) - 10 min) ait dépassé
#    la fin de sa fenêtre : il est ignoré par l'agrégation (mais reste visible dans le flux brut).
queries.append(parsed.withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "10 minutes"), "city").count()
    .writeStream.queryName("windowed_wm").format("console").outputMode("update")
    .option("numRows", 20).option("truncate", False).option("checkpointLocation", ck("window"))
    .trigger(processingTime="20 seconds").start())

def monitor():
    while any(q.isActive for q in queries):
        time.sleep(30)
        for q in queries:
            p = q.lastProgress
            if p:
                wm = (p.get("eventTime") or {}).get("watermark")
                drop = sum(o.get("numRowsDroppedByWatermark", 0) for o in p.get("stateOperators", []))
                print(f"[PROGRESS] {q.name}: batch={p['batchId']} lignes={p['numInputRows']} "
                      f"débit={p.get('inputRowsPerSecond', 0):.1f}/s durée_batch={p['durationMs'].get('triggerExecution')}ms "
                      f"watermark={wm} lignes_ignorées_par_watermark={drop}", flush=True)
threading.Thread(target=monitor, daemon=True).start()

spark.streams.awaitAnyTermination(DURATION)
print(f"[INFO] Arrêt après {DURATION} s")
for q in queries: q.stop()
input("Capture localhost:4040 puis Entrée pour fermer... ")
spark.stop()
