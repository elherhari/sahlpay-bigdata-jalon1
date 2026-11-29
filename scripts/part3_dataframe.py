"""PARTIE 3 : Spark SQL et DataFrames."""
from pyspark.sql import functions as F
from pyspark.sql.types import *
from common import get_spark, timed, HISTORY, MERCHANTS

spark = get_spark("SahlPay-Part3-DF")

# 1) schémas explicites (sans inférence)
tx_schema = StructType([
    StructField("tx_id", StringType()), StructField("type", StringType()),
    StructField("payer_wallet", StringType()), StructField("payee_id", StringType()),
    StructField("device_id", StringType()), StructField("city", StringType()),
    StructField("channel", StringType()), StructField("status", StringType()),
    StructField("amount_mad", DoubleType()), StructField("event_time", StringType()),
])
# !! ADAPTER les noms de champs à ton merchants.json
m_schema = StructType([
    StructField("merchant_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("category", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])
tx = (spark.read.schema(tx_schema).json(HISTORY)
      .withColumn("event_time", F.to_timestamp("event_time")))
# multiLine=True si merchants.json est un tableau [ {...}, {...} ] ; l'enlever si 1 objet par ligne
merchants = spark.read.schema(m_schema).option("multiLine", True).json(MERCHANTS)
completed = tx.filter(F.col("status") == "COMPLETED")

# 2) montant par ville : API DataFrame puis SQL
def df_api():
    return completed.groupBy("city").agg(F.sum("amount_mad").alias("total_mad"),
                                         F.avg("amount_mad").alias("avg_mad")).collect()
_, t_df = timed("DataFrame API", df_api)

completed.createOrReplaceTempView("tx_completed")
def sql_api():
    return spark.sql("""SELECT city, SUM(amount_mad) total_mad, AVG(amount_mad) avg_mad
                        FROM tx_completed GROUP BY city ORDER BY total_mad DESC""").collect()
res, t_sql = timed("Spark SQL", sql_api)
for r in res: print(r)

# 3) jointure P2M x merchants -> montant par catégorie et ville
p2m = completed.filter(F.col("type") == "P2M")
joined = (p2m.alias("t").join(merchants.alias("m"), F.col("t.payee_id") == F.col("m.merchant_id"), "inner")
          .groupBy(F.col("m.category"), F.col("t.city")).agg(F.sum("t.amount_mad").alias("total_mad")))
joined.orderBy(F.desc("total_mad")).show(20, False)

# 4) UDF vs when/otherwise
def amount_band(a):
    if a is None: return None
    return "micro" if a < 50 else ("standard" if a <= 2000 else "eleve")
amount_band_udf = F.udf(amount_band, StringType())
spark.udf.register("amount_band", amount_band, StringType())

native = (F.when(F.col("amount_mad") < 50, "micro")
           .when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve"))
_, t_udf = timed("UDF Python", lambda: tx.withColumn("band", amount_band_udf("amount_mad")).groupBy("band").count().collect())
_, t_nat = timed("when/otherwise", lambda: tx.withColumn("band", native).groupBy("band").count().collect())

# 5) Silver : Parquet partitionné par city
silver = tx.withColumn("amount_band", native)
silver.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/silver/transactions_history/")

# 6) explain(True) sur la jointure
print("\n=== explain(True) ===")
joined.explain(True)
# BroadcastHashJoin : p2m.join(F.broadcast(merchants), ...)
# SortMergeJoin     : spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1) puis relancer

print(f"\nRÉSUMÉ TEMPS  DF={t_df:.2f}s  SQL={t_sql:.2f}s  UDF={t_udf:.2f}s  when={t_nat:.2f}s")
input("Capture localhost:4040 puis Entree pour fermer"); spark.stop()
