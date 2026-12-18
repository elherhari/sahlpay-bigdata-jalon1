"""Relecture batch de la table Delta Gold + DESCRIBE HISTORY + contenu des checkpoints."""
from common import *
spark = get_spark("SahlPay-GoldCheck", delta=True); spark.sparkContext.setLogLevel("WARN")
path = f"{LAKE}/gold/kpi_city_10min"
df = spark.read.format("delta").load(path)
print("Lignes Gold :", df.count()); df.orderBy("window_start", "city").show(20, False)
print("=== DESCRIBE HISTORY ===")
spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "timestamp", "operation", "operationMetrics").show(10, False)
for name in ["kpi_reject_rate_sliding", "kpi_sessions_device"]:
    d = spark.read.format("delta").load(f"{LAKE}/gold/{name}"); print(name, ":", d.count(), "lignes"); d.show(5, False)
