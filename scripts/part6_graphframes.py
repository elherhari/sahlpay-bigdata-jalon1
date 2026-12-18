"""PARTIE 6 - GraphFrames (PySpark) : contrôles, motifs find(), degrés, composantes, anomalies, export Parquet."""
import json, os
from pyspark.sql import functions as F
from common import *

# Seuils explicites (à justifier dans le rapport)
TH_DEVICE = 5        # appareil partagé : >= 5 comptes distincts
TH_COLLECT = 10      # compte collecteur : >= 10 émetteurs distincts ...
TH_SMALL = 100.0     # ... avec un montant moyen reçu <= 100 MAD
TH_CC_MIN, TH_CC_MAX = 8, 100   # composante connexe "inhabituelle" : 8 à 100 sommets (au-delà : composante géante, non analysée)

spark = get_spark("SahlPay-Part6-GraphFrames", extra=[GRAPHFRAMES_PKG]); spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(f"{LAKE}/checkpoints/graphframes_cc")
from graphframes import GraphFrame

v = spark.read.parquet(f"{LAKE}/graph/vertices"); e = spark.read.parquet(f"{LAKE}/graph/edges")
g = GraphFrame(v, e)

# --- contrôles
print("Sommets par type :"); v.groupBy("type").count().show()
print("Arêtes par type  :"); e.groupBy("relationship").count().show()
orph = e.join(v.select(F.col("id").alias("src")), "src", "left_anti").count() + \
       e.join(v.select(F.col("id").alias("dst")), "dst", "left_anti").count()
print("Arêtes orphelines :", orph)

g_dev = GraphFrame(v, e.filter("relationship = 'USES_DEVICE'"))
e_tr = e.filter("relationship = 'TRANSFERS_TO'").cache()

transfer_ids = (
    e_tr.select(F.col("src").alias("id"))
    .union(e_tr.select(F.col("dst").alias("id")))
    .distinct()
)

v_tr = v.join(transfer_ids, "id", "left_semi").cache()
g_tr = GraphFrame(v_tr, e_tr)

print("\n========== SOUS-GRAPHE DES TRANSFERTS ==========")
print("Sommets P2P :", v_tr.count())
print("Aretes P2P :", e_tr.count())

# --- motif 1 : appareil partagé  (a)-[]->(d); (b)-[]->(d)
shared_pairs = g_dev.find("(a)-[]->(d); (b)-[]->(d)").filter("a.id < b.id")
print("Exemples de comptes partageant un appareil :")
shared_pairs.select(F.col("a.id").alias("compte_a"), F.col("b.id").alias("compte_b"), F.col("d.id").alias("appareil")).show(5, False)
# --- motif 2 : transferts circulaires  A -> B -> C -> A  (a = plus petit id pour ne compter qu'une fois)
cycles = g_tr.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)").filter("a.id < b.id AND a.id < c.id AND b.id != c.id")
print("Cycles de transferts :"); cycles.select(F.col("a.id").alias("A"), F.col("b.id").alias("B"), F.col("c.id").alias("C")).show(10, False)
# --- motif 3 : chaînes compte -> compte -> commerçant
chains = g.find("(a)-[e1]->(b); (b)-[e2]->(m)").filter("e1.relationship = 'TRANSFERS_TO' AND e2.relationship = 'PAYS'")
print("Chaînes compte -> compte -> commerçant :", chains.count())

# --- degrés (graphe des transferts) + temps
def degs():
    d = g_tr.degrees.cache()
    d.count()
    return d

total_degrees, t_deg = timed(
    "GraphFrames total degrees (calcul + materialisation)",
    degs
)

degrees = (
    total_degrees
    .join(g_tr.inDegrees, "id", "left")
    .join(g_tr.outDegrees, "id", "left")
    .na.fill(0)
)

degrees.write.mode("overwrite").parquet(
    f"{LAKE}/graph/gf_degrees"
)

print("\n========== TOP 5 DEGRES ENTRANTS ==========")
degrees.orderBy(F.desc("inDegree")).show(5, False)


# --- anomalies
def anomaly(df, typ, ent, metric, val, reason):
    return df.select(F.lit(typ).alias("anomaly_type"), ent.alias("entity_id"), F.lit(metric).alias("metric"),
                     val.cast("double").alias("value"), F.lit(reason).alias("reason"))
a_dev = anomaly(g_dev.inDegrees.filter(F.col("inDegree") >= TH_DEVICE), "shared_device", F.col("id"),
                "n_accounts", F.col("inDegree"), f"appareil utilisé par >= {TH_DEVICE} comptes")
a_cyc = anomaly(cycles, "circular_transfer", F.concat_ws(">", F.col("a.id"), F.col("b.id"), F.col("c.id")),
                "cycle_length", F.lit(3), "cycle de 3 transferts A>B>C>A")
recv = (e.filter("relationship = 'TRANSFERS_TO'").groupBy("dst")
          .agg(F.count("*").alias("senders"), F.sum("n_tx").alias("n"), F.sum("total_mad").alias("tot"))
          .withColumn("avg_amount", F.col("tot") / F.col("n")))
a_col = anomaly(recv.filter((F.col("senders") >= TH_COLLECT) & (F.col("avg_amount") <= TH_SMALL)), "collector_account",
                F.col("dst"), "n_senders", F.col("senders"), f">= {TH_COLLECT} émetteurs, montant moyen <= {TH_SMALL} MAD")
sizes = g_tr.connectedComponents().groupBy("component").count()
a_cc = anomaly(sizes.filter((F.col("count") >= TH_CC_MIN) & (F.col("count") <= TH_CC_MAX)), "large_component",
               F.col("component").cast("string"), "component_size", F.col("count"),
               f"composante connexe de {TH_CC_MIN} à {TH_CC_MAX} sommets")
anomalies = a_dev.unionByName(a_cyc).unionByName(a_col).unionByName(a_cc).cache()
anomalies.write.mode("overwrite").partitionBy("anomaly_type").parquet(f"{LAKE}/gold/graph_analysis/")
print("=== Liste des cas suspects ==="); anomalies.orderBy("anomaly_type", F.desc("value")).show(40, False)
anomalies.groupBy("anomaly_type").count().show()

# --- scénarios injectés retrouvés ? (ground_truth.json écrit par producer_test.py ; à adapter au producer.py du prof)
gt_path = os.environ.get("GROUND_TRUTH", "ground_truth.json")
if os.path.exists(gt_path):
    gt = json.load(open(gt_path)); rows = anomalies.collect()
    for typ, truth in gt.items():
        found = {r.entity_id for r in rows if r.anomaly_type == typ}
        tp = found & set(truth); fp = found - set(truth); fn = set(truth) - found
        print(f"[VÉRIF] {typ:18s} injectés={len(truth)} retrouvés={len(tp)} manqués={len(fn)} suspects non injectes={len(fp)} {sorted(fp)[:5]}")
else:
    print("[VÉRIF] pas de ground_truth.json : comparer manuellement avec les scénarios du producer.py du professeur")

spark.stop()
