from common import *
from pyspark.sql import functions as F

spark = get_spark("SahlPay-Verify-Graph")
spark.sparkContext.setLogLevel("WARN")

try:
    v = spark.read.parquet(f"{LAKE}/graph/vertices").cache()
    e = spark.read.parquet(f"{LAKE}/graph/edges").cache()

    print("\n========== GRAPHE PARQUET ==========")
    nv = v.count()
    ne = e.count()

    print("Total sommets :", nv)
    print("Total aretes :", ne)

    print("\n========== SCHEMA DES SOMMETS ==========")
    v.printSchema()

    print("\n========== SCHEMA DES ARETES ==========")
    e.printSchema()

    print("\n========== EXEMPLES DE SOMMETS ==========")
    v.show(5, False)

    print("\n========== EXEMPLES D'ARETES ==========")
    e.show(5, False)

    print("\n========== CONTROLE DES DOUBLONS ==========")
    dv = nv - v.select("id").distinct().count()
    de = ne - e.select(
        "src", "dst", "relationship"
    ).distinct().count()

    print("Sommets dupliques :", dv)
    print("Aretes dupliquees :", de)

    print("\n========== INTEGRITE REFERENTIELLE ==========")
    osrc = e.join(
        v.select(F.col("id").alias("src")),
        "src", "left_anti"
    ).count()

    odst = e.join(
        v.select(F.col("id").alias("dst")),
        "dst", "left_anti"
    ).count()

    print("Sources orphelines :", osrc)
    print("Destinations orphelines :", odst)

    print("\n========== COHERENCE DES RELATIONS ==========")

    typed = (
        e.join(
            v.select(
                F.col("id").alias("src"),
                F.col("type").alias("src_type")
            ), "src"
        ).join(
            v.select(
                F.col("id").alias("dst"),
                F.col("type").alias("dst_type")
            ), "dst"
        )
    )

    typed.groupBy(
        "relationship", "src_type", "dst_type"
    ).count().show(False) if False else typed.groupBy(
        "relationship", "src_type", "dst_type"
    ).count().show(20, False)

    valid = (
        (F.col("src_type") == "wallet") &
        (
            ((F.col("relationship") == "USES_DEVICE") &
             (F.col("dst_type") == "device")) |
            ((F.col("relationship") == "PAYS") &
             (F.col("dst_type") == "merchant")) |
            ((F.col("relationship") == "TRANSFERS_TO") &
             (F.col("dst_type") == "wallet"))
        )
    )

    invalid = typed.filter(
        ~F.coalesce(valid, F.lit(False))
    ).count()

    print("Relations invalides :", invalid)

    print("\n========== AGREGATION DES TRANSACTIONS ==========")

    totals = e.groupBy("relationship").agg(
        F.count("*").alias("n_edges"),
        F.sum("n_tx").alias("n_transactions"),
        F.round(F.sum("total_mad"), 2).alias("montant_total")
    )

    totals.show(20, False)

    counts = {
        r.relationship: r.n_transactions
        for r in totals.collect()
    }

    assert nv == 4591
    assert ne == 4761
    assert dv == 0 and de == 0
    assert osrc == 0 and odst == 0
    assert invalid == 0
    assert counts == {
        "USES_DEVICE": 3355,
        "PAYS": 2398,
        "TRANSFERS_TO": 957
    }

    print("\n========== VALIDATION FINALE ==========")
    print("Lecture Parquet : OK")
    print("Unicite des identifiants : OK")
    print("Integrite referentielle : OK")
    print("Coherence des relations : OK")
    print("Conservation des transactions : OK")
    print("RESULTAT GLOBAL : SUCCESS")

finally:
    spark.stop()
