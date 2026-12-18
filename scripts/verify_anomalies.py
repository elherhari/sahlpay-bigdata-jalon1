"""PARTIE 6 - Validation approfondie des anomalies injectees."""

import json
from pyspark.sql import functions as F
from common import *

spark = get_spark("SahlPay-Part6-VerifyAnomalies")
spark.sparkContext.setLogLevel("WARN")

try:
    e = spark.read.parquet(f"{LAKE}/graph/edges").cache()

    anomalies = spark.read.parquet(
        f"{LAKE}/gold/graph_analysis"
    ).cache()

    # 1. Appareil partage
    print("\n========== APPAREIL PARTAGE ==========")

    shared = e.filter(
        (F.col("relationship") == "USES_DEVICE")
        & (F.col("dst") == "D-FRAUD-001")
    )

    shared.select(
        "src", "dst", "n_tx", "total_mad"
    ).orderBy("src").show(20, False)

    n_accounts = shared.select("src").distinct().count()

    print("Appareil : D-FRAUD-001")
    print("Nombre de comptes distincts :", n_accounts)
    print("Seuil de detection : 5")

    assert n_accounts == 12

    # 2. Transfert circulaire
    print("\n========== TRANSFERT CIRCULAIRE ==========")

    expected_pairs = [
        ("W-CYC-A", "W-CYC-B"),
        ("W-CYC-B", "W-CYC-C"),
        ("W-CYC-C", "W-CYC-A")
    ]

    expected = spark.createDataFrame(
        expected_pairs, ["src", "dst"]
    )

    cycle = e.filter(
        F.col("relationship") == "TRANSFERS_TO"
    ).join(expected, ["src", "dst"], "inner")

    cycle.select(
        "src", "dst", "n_tx", "total_mad"
    ).orderBy("src").show(10, False)

    n_cycle = cycle.select("src", "dst").distinct().count()

    print("Nombre de liens du cycle :", n_cycle)
    print("Cycle attendu : A -> B -> C -> A")

    assert n_cycle == 3

    # 3. Compte collecteur
    print("\n========== COMPTE COLLECTEUR ==========")

    collector = e.filter(
        (F.col("relationship") == "TRANSFERS_TO")
        & (F.col("dst") == "W-COLL-001")
    )

    collector.select(
        "src", "dst", "n_tx", "total_mad"
    ).orderBy("src").show(30, False)

    stats = collector.agg(
        F.countDistinct("src").alias("senders"),
        F.sum("n_tx").alias("transactions"),
        F.sum("total_mad").alias("total")
    ).first()

    avg = stats["total"] / stats["transactions"]

    print("Compte : W-COLL-001")
    print("Emetteurs distincts :", stats["senders"])
    print("Nombre de transactions :", stats["transactions"])
    print(f"Montant total : {stats['total']:.2f} MAD")
    print(f"Montant moyen : {avg:.2f} MAD")
    print("Seuil emetteurs : 10")
    print("Seuil montant moyen : 100 MAD")

    assert stats["senders"] == 25
    assert avg <= 100.0

    # 4. Comparaison avec la verite terrain
    print("\n========== VALIDATION GROUND TRUTH ==========")

    with open("ground_truth.json", encoding="utf-8") as f:
        gt = json.load(f)

    rows = anomalies.select(
        "anomaly_type", "entity_id"
    ).collect()

    total_tp = 0
    total_fn = 0
    total_extra = 0

    for typ, truth in gt.items():
        truth = set(truth)

        found = {
            r.entity_id for r in rows
            if r.anomaly_type == typ
        }

        tp = len(found & truth)
        fn = len(truth - found)
        extra = len(found - truth)

        total_tp += tp
        total_fn += fn
        total_extra += extra

        print(
            f"{typ}: TP={tp}, FN={fn}, "
            f"suspects non injectes={extra}"
        )

    recall = total_tp / (total_tp + total_fn) * 100

    print("\n========== BILAN DE DETECTION ==========")
    print("Scenarios injectes :", total_tp + total_fn)
    print("Scenarios retrouves :", total_tp)
    print("Scenarios manques :", total_fn)
    print("Suspects non injectes (types etiquetes) :", total_extra)
    print(f"Taux de detection : {recall:.2f} %")

    print("\n========== COMPOSANTES SUPPLEMENTAIRES ==========")

    components = anomalies.filter(
        F.col("anomaly_type") == "large_component"
    )

    components.orderBy(F.desc("value")).show(20, False)

    print("Composantes signalees :", components.count())
    print("Composantes sans etiquettes de reference")

    assert total_tp == 3
    assert total_fn == 0
    assert total_extra == 0

    print("\n========== VALIDATION FINALE ==========")
    print("Appareil partage : OK")
    print("Transfert circulaire : OK")
    print("Compte collecteur : OK")
    print("Ground truth : OK")
    print("RESULTAT GLOBAL : SUCCESS")

finally:
    spark.stop()
