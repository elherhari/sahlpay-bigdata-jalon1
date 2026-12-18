"""PARTIE 6 - étape 1 : préparer sommets et arêtes depuis la couche Silver (transactions COMPLETED).
Sommets : wallets, devices, merchants ; arêtes : USES_DEVICE, PAYS, TRANSFERS_TO (agrégées : nb et montant total).
Les arêtes orphelines (extrémité absente des sommets) sont exclues. Sortie : lake/graph/vertices et lake/graph/edges."""
from pyspark.sql import functions as F
from common import *

spark = get_spark("SahlPay-Part6-Prepare"); spark.sparkContext.setLogLevel("WARN")
SRC = __import__("os").environ.get("SILVER_PATH", f"{LAKE}/silver/transactions_clean")
silver = spark.read.parquet(SRC)
done = silver.filter(F.col("status") == "COMPLETED").dropDuplicates(["tx_id", "status"]).cache()
print("Transactions COMPLETED utilisées :", done.count())

def vtx(df, idcol, vtype):
    return (df.select(F.col(idcol).alias("id")).where(F.col("id").isNotNull()).distinct()
              .withColumn("type", F.lit(vtype)).withColumn("name", F.lit(None).cast("string"))
              .withColumn("city", F.lit(None).cast("string")).withColumn("category", F.lit(None).cast("string")))

wallets = vtx(done.select(F.col("payer_wallet").alias("w")).union(
              done.filter(F.col("type") == "P2P").select(F.col("payee_id").alias("w"))), "w", "wallet")
devices = vtx(done, "device_id", "device")
merchants = (spark.read.schema(m_schema).option("multiLine", True).json(MERCHANTS)
             .select(F.col("merchant_id").alias("id"), F.lit("merchant").alias("type"), "name", "city", "category"))
vertices = wallets.unionByName(devices).unionByName(merchants).dropDuplicates(["id"]).cache()

def edges(df, src, dst, rel):
    return (df.where(F.col(src).isNotNull() & F.col(dst).isNotNull()).groupBy(F.col(src).alias("src"), F.col(dst).alias("dst"))
              .agg(F.count("*").alias("n_tx"), F.round(F.sum("amount_mad"), 2).alias("total_mad"))
              .withColumn("relationship", F.lit(rel)))
e_all = (edges(done, "payer_wallet", "device_id", "USES_DEVICE")
         .unionByName(edges(done.filter(F.col("type") == "P2M"), "payer_wallet", "payee_id", "PAYS"))
         .unionByName(edges(done.filter(F.col("type") == "P2P"), "payer_wallet", "payee_id", "TRANSFERS_TO")))
ids = vertices.select("id")
e_ok = (e_all.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
              .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi")
              .select("src", "dst", "relationship", "n_tx", "total_mad"))
print("Arêtes avant / après exclusion des orphelines :", e_all.count(), "/", e_ok.count())
vertices.write.mode("overwrite").parquet(f"{LAKE}/graph/vertices")
e_ok.write.mode("overwrite").parquet(f"{LAKE}/graph/edges")
print("Sommets par type :"); vertices.groupBy("type").count().show()
print("Arêtes par type  :"); e_ok.groupBy("relationship").count().show()

spark.stop()
