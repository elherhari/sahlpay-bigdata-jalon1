"""Validation batch des KPI Gold a partir des donnees Silver."""
from pyspark.sql import functions as F
from common import *

spark = get_spark("SahlPay-VerifyGold", delta=True)
spark.sparkContext.setLogLevel("WARN")

try:
    silver = spark.read.parquet(
        f"{LAKE}/silver/transactions_clean"
    ).cache()

    watermark = F.to_timestamp(
        F.lit("2026-12-18 11:30:15")
    )

    print("\n========== BASE DE VALIDATION ==========")
    print("Total Silver :", silver.count())
    print("Watermark : 2026-12-18 11:30:15 UTC")

    def verify(name, expected, keys, columns, end_col):
        actual = spark.read.format("delta").load(
            f"{LAKE}/gold/{name}"
        ).cache()

        expected = expected.cache()
        expected.count()

        expected = expected.filter(
            F.col(end_col) <= watermark
        ).select(*columns).cache()

        actual = actual.select(*columns)

        ne = expected.count()
        na = actual.count()

        duplicates = na - actual.select(*keys).distinct().count()

        missing = expected.exceptAll(actual)
        unexpected = actual.exceptAll(expected)

        nm = missing.count()
        nu = unexpected.count()

        print("\n========== " + name.upper() + " ==========")
        print("Lignes attendues :", ne)
        print("Lignes Gold :", na)
        print("Doublons Gold :", duplicates)
        print("Lignes attendues absentes :", nm)
        print("Lignes Gold inattendues :", nu)

        ok = ne == na and duplicates == nm == nu == 0

        if not ok:
            print("Exemples attendus absents :")
            missing.show(10, False)
            print("Exemples Gold inattendus :")
            unexpected.show(10, False)

        print("RESULTAT :", "SUCCESS" if ok else "ECART")

        return ok

    tumbling = (
        silver.filter(F.col("status") == "COMPLETED")
        .groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(
            F.count("*").alias("n_tx"),
            F.round(F.sum("amount_mad"), 2).alias("total_mad")
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city", "n_tx", "total_mad"
        )
    )

    sliding = (
        silver.groupBy(
            F.window("event_time", "10 minutes", "5 minutes"),
            "city"
        )
        .agg(
            F.count("*").alias("n_events"),
            F.round(
                F.sum(
                    F.when(F.col("status") == "REJECTED", 1)
                    .otherwise(0)
                ) / F.count("*"), 4
            ).alias("reject_rate")
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city", "n_events", "reject_rate"
        )
    )

    sessions = (
        silver.groupBy(
            "device_id",
            F.session_window("event_time", "5 minutes")
        )
        .agg(
            F.count("*").alias("n_tx"),
            F.min("event_time").alias("first_event"),
            F.max("event_time").alias("last_event")
        )
        .select(
            "device_id",
            F.col("session_window.start").alias("session_start"),
            F.col("session_window.end").alias("session_end"),
            "n_tx",
            (
                F.unix_timestamp("last_event")
                - F.unix_timestamp("first_event")
            ).alias("duration_s")
        )
    )

    a = verify(
        "kpi_city_10min",
        tumbling,
        ["window_start", "window_end", "city"],
        ["window_start", "window_end", "city", "n_tx", "total_mad"],
        "window_end"
    )

    b = verify(
        "kpi_reject_rate_sliding",
        sliding,
        ["window_start", "window_end", "city"],
        ["window_start", "window_end", "city", "n_events", "reject_rate"],
        "window_end"
    )

    c = verify(
        "kpi_sessions_device",
        sessions,
        ["device_id", "session_start", "session_end"],
        ["device_id", "session_start", "session_end", "n_tx", "duration_s"],
        "session_end"
    )

    print("\n========== VALIDATION GOLD FINALE ==========")
    print("Tumbling :", "OK" if a else "ECART")
    print("Sliding :", "OK" if b else "ECART")
    print("Sessions :", "OK" if c else "ECART")
    print("RESULTAT GLOBAL :", "SUCCESS" if a and b and c else "ECART")

finally:
    spark.stop()