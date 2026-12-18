import json
import tempfile
from pathlib import Path
from pyspark.sql import functions as F
from common import get_spark

spark = get_spark("SahlPay-Test-Watermark")
spark.sparkContext.setLogLevel("WARN")

# Dossiers temporaires isoles
root = Path(tempfile.mkdtemp(
    prefix="sahlpay_wm_",
    dir="/home/work"
))
source = root / "input"
source.mkdir()

stream = (
    spark.readStream
    .schema("tx_id STRING, city STRING, event_time STRING")
    .json(str(source))
    .withColumn("event_time", F.to_timestamp("event_time"))
)

result = (
    stream.withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "10 minutes"), "city")
    .count()
)

query = (
    result.writeStream
    .queryName("watermark_test")
    .format("console")
    .outputMode("update")
    .option("truncate", False)
    .option("checkpointLocation", str(root / "checkpoint"))
    .start()
)

def inject(number, tx_id, event_time):
    event = {
        "tx_id": tx_id,
        "city": "Rabat",
        "event_time": event_time
    }

    path = source / f"event_{number}.json"
    path.write_text(json.dumps(event) + "\n")

    print(f"\nINJECTION : {tx_id} | {event_time}", flush=True)
    query.processAllAvailable()

try:
    inject(1, "TX-INITIAL", "2026-12-18T10:05:00Z")
    inject(2, "TX-RECENT", "2026-12-18T10:20:00Z")
    inject(3, "TX-LATE-15MIN", "2026-12-18T10:05:00Z")

    dropped = 0

    print("\n========== WATERMARK RESULTS ==========")

    for p in query.recentProgress:
        wm = (p.get("eventTime") or {}).get("watermark")
        drop = sum(
            op.get("numRowsDroppedByWatermark", 0)
            for op in p.get("stateOperators", [])
        )
        dropped += drop

        print(
            f"Batch={p['batchId']} | "
            f"Input={p['numInputRows']} | "
            f"Watermark={wm} | "
            f"Dropped={drop}"
        )

    print("TOTAL EVENTS DROPPED :", dropped)

    if dropped == 1:
        print("TEST WATERMARK : SUCCESS")
    else:
        print("TEST WATERMARK : TO VERIFY")

finally:
    query.stop()
    spark.stop()