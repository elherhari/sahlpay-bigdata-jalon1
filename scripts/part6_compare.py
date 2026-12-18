"""PARTIE 6 - Validation de la concordance GraphFrames / GraphX."""

from pyspark.sql import functions as F
from common import *

spark = get_spark("SahlPay-Part6-Compare")
spark.sparkContext.setLogLevel("WARN")

try:
    gf = spark.read.parquet(
        f"{LAKE}/graph/gf_degrees"
    ).select("id", F.col("degree").alias("gf_degree")).cache()

    gx = spark.read.parquet(
        f"{LAKE}/graph/graphx_degrees"
    ).select("id", F.col("degree").alias("gx_degree")).cache()

    n_gf = gf.count()
    n_gx = gx.count()

    dup_gf = n_gf - gf.select("id").distinct().count()
    dup_gx = n_gx - gx.select("id").distinct().count()

    null_gf = gf.filter(
        F.col("id").isNull() | F.col("gf_degree").isNull()
    ).count()

    null_gx = gx.filter(
        F.col("id").isNull() | F.col("gx_degree").isNull()
    ).count()

    print("\n========== CONTROLE DES DONNEES ==========")
    print("Sommets GraphFrames :", n_gf)
    print("Sommets GraphX :", n_gx)
    print("Doublons GraphFrames :", dup_gf)
    print("Doublons GraphX :", dup_gx)
    print("Valeurs nulles GraphFrames :", null_gf)
    print("Valeurs nulles GraphX :", null_gx)

    assert dup_gf == dup_gx == 0, "Identifiants dupliques"
    assert null_gf == null_gx == 0, "Valeurs nulles"

    j = gf.join(gx, "id", "full_outer").cache()

    n = j.count()

    same = j.filter(
        F.col("gf_degree") == F.col("gx_degree")
    ).count()

    missing_gf = j.filter(F.col("gf_degree").isNull()).count()
    missing_gx = j.filter(F.col("gx_degree").isNull()).count()

    different = j.filter(
        F.col("gf_degree").isNotNull()
        & F.col("gx_degree").isNotNull()
        & (F.col("gf_degree") != F.col("gx_degree"))
    ).count()

    concordance = 100.0 * same / n if n else 0.0

    print("\n========== COMPARAISON GRAPHFRAMES / GRAPHX ==========")
    print("Sommets compares :", n)
    print("Degres identiques :", same)
    print("Degres differents :", different)
    print("Identifiants absents de GraphFrames :", missing_gf)
    print("Identifiants absents de GraphX :", missing_gx)
    print(f"Taux de concordance : {concordance:.2f} %")

    sum_gf = gf.agg(F.sum("gf_degree")).first()[0]
    sum_gx = gx.agg(F.sum("gx_degree")).first()[0]

    n_edges = spark.read.parquet(
        f"{LAKE}/graph/edges"
    ).filter(
        F.col("relationship") == "TRANSFERS_TO"
    ).count()

    print("\n========== VALIDATION MATHEMATIQUE ==========")
    print("Nombre d'aretes P2P :", n_edges)
    print("Somme des degres GraphFrames :", sum_gf)
    print("Somme des degres GraphX :", sum_gx)
    print("Somme theorique (2 x E) :", 2 * n_edges)

    print("\n========== TOP 10 DEGRES COMPARES ==========")
    j.orderBy(F.desc("gf_degree"), F.asc("id")).show(10, False)

    print("\n========== DIVERGENCES ==========")
    j.filter(
        F.col("gf_degree").isNull()
        | F.col("gx_degree").isNull()
        | (F.col("gf_degree") != F.col("gx_degree"))
    ).show(20, False)

    assert n_gf == n_gx == n == 1033
    assert n_edges == 633
    assert same == n
    assert different == missing_gf == missing_gx == 0
    assert sum_gf == sum_gx == 2 * n_edges

    print("\n========== VALIDATION FINALE ==========")
    print("Integrite des identifiants : OK")
    print("Concordance des degres : OK")
    print("Coherence mathematique : OK")
    print("RESULTAT GLOBAL : SUCCESS")

finally:
    spark.stop()
