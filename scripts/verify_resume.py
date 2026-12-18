"""Verification de reprise Kafka-Silver par comptages et comparaison exacte des cles."""
from pyspark.sql import functions as F
from common import *

spark = get_spark("SahlPay-VerifyResume", extra=[KAFKA_PKG])
spark.sparkContext.setLogLevel("WARN")

try:
    k = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "true")
        .load()
        .select(F.from_json(F.col("value").cast("string"), tx_schema).alias("d"))
        .select("d.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .cache()
    )

    valid = k.filter(
        F.col("tx_id").isNotNull()
        & F.col("status").isNotNull()
        & F.col("event_time").isNotNull()
    ).cache()

    s = spark.read.parquet(
        f"{LAKE}/silver/transactions_clean"
    ).cache()

    keys = ["tx_id", "status"]

    kk = valid.select(*keys).distinct().cache()
    sk = s.select(*keys).distinct().cache()

    kt = k.count()
    kv = valid.count()
    kd = kk.count()
    st = s.count()
    sd = sk.count()

    missing = kk.join(sk, keys, "left_anti")
    unexpected = sk.join(kk, keys, "left_anti")

    nm = missing.count()
    nu = unexpected.count()

    unique_offsets = s.select(
        "kafka_partition", "kafka_offset"
    ).distinct().count()

    print("\n========== KAFKA ==========")
    print("Total Kafka :", kt)
    print("Evenements invalides :", kt - kv)
    print("Evenements valides :", kv)
    print("Cles metier uniques :", kd)
    print("Doublons Kafka :", kv - kd)

    print("\n========== SILVER ==========")
    print("Total Silver :", st)
    print("Cles metier uniques :", sd)
    print("Doublons Silver :", st - sd)
    print("Offsets uniques Silver :", unique_offsets)
    print("Doublons offsets Silver :", st - unique_offsets)

    print("\n========== COMPARAISON EXACTE ==========")
    print("Cles manquantes dans Silver :", nm)
    print("Cles inattendues dans Silver :", nu)

    if nm:
        print("Exemples de cles manquantes :")
        missing.show(20, False)

    if nu:
        print("Exemples de cles inattendues :")
        unexpected.show(20, False)

    print("\n========== RESULTAT FINAL ==========")

    if nm == 0 and nu == 0 and st == sd == kd == unique_offsets:
        print("SUCCESS : aucune cle valide manquante, aucun doublon")
        print("EXACTLY-ONCE : test de reprise valide")
    else:
        print("ECART DETECTE : analyse necessaire")
        print("Verifier notamment les evenements tardifs et le watermark")

finally:
    spark.stop()