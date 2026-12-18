"""PARTIE 6 - Validation finale des exports Parquet."""

from pyspark.sql import functions as F
from common import *

spark = get_spark("SahlPay-Part6-VerifyExports")
spark.sparkContext.setLogLevel("WARN")

try:
    exports = [
        ("graph/vertices", 4591),
        ("graph/edges", 4761),
        ("graph/gf_degrees", 1033),
        ("graph/graphx_degrees", 1033),
        ("graph/graphx_pagerank", 1033),
        ("gold/graph_analysis", 9)
    ]

    print("\n========== VALIDATION DES EXPORTS PARQUET ==========")

    for path, expected in exports:
        df = spark.read.parquet(f"{LAKE}/{path}")
        actual = df.count()

        print(
            f"{path} : {actual} lignes "
            f"(attendu : {expected})"
        )

        assert actual == expected, f"Export incorrect : {path}"

    print("\n========== VALIDATION PAGERANK ==========")

    pr = spark.read.parquet(
        f"{LAKE}/graph/graphx_pagerank"
    ).cache()

    duplicates = pr.count() - pr.select("id").distinct().count()

    invalid = pr.filter(
        F.col("id").isNull()
        | F.col("pagerank").isNull()
        | F.isnan("pagerank")
        | (F.col("pagerank") <= 0)
        | (F.col("pagerank") == float("inf"))
    ).count()

    gx = spark.read.parquet(
        f"{LAKE}/graph/graphx_degrees"
    )

    missing = gx.select("id").join(
        pr.select("id"), "id", "left_anti"
    ).count()

    unexpected = pr.select("id").join(
        gx.select("id"), "id", "left_anti"
    ).count()

    print("Identifiants dupliques :", duplicates)
    print("Valeurs invalides :", invalid)
    print("Comptes manquants :", missing)
    print("Comptes inattendus :", unexpected)

    assert duplicates == invalid == missing == unexpected == 0

    pr.orderBy(F.desc("pagerank")).show(5, False)

    print("\n========== SCHEMA GOLD GRAPH ANALYSIS ==========")

    an = spark.read.parquet(
        f"{LAKE}/gold/graph_analysis"
    ).cache()

    an.printSchema()

    print("\n========== PARTITIONS DES ANOMALIES ==========")

    an.groupBy("anomaly_type").count().orderBy(
        "anomaly_type"
    ).show(20, False)

    counts = {
        r.anomaly_type: r["count"]
        for r in an.groupBy("anomaly_type").count().collect()
    }

    assert counts == {
        "shared_device": 1,
        "circular_transfer": 1,
        "collector_account": 1,
        "large_component": 6
    }

    print("\n========== CONTROLE INTEGRITE GOLD ==========")

    duplicates_an = an.count() - an.select(
        "anomaly_type", "entity_id"
    ).distinct().count()

    invalid_an = an.filter(
        F.col("entity_id").isNull()
        | F.col("anomaly_type").isNull()
        | F.col("metric").isNull()
        | F.col("value").isNull()
        | F.isnan("value")
        | F.col("reason").isNull()
    ).count()

    print("Signalements dupliques :", duplicates_an)
    print("Signalements invalides :", invalid_an)

    assert duplicates_an == invalid_an == 0

    print("\n========== VALIDATION FINALE ==========")
    print("Lecture des 6 exports : OK")
    print("Integrite PageRank : OK")
    print("Partitionnement Gold : OK")
    print("Integrite des signalements : OK")
    print("RESULTAT GLOBAL : SUCCESS")

finally:
    spark.stop()
