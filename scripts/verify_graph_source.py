from common import *
from pyspark.sql import functions as F

spark = get_spark("SahlPay-Graph-Validation")
spark.sparkContext.setLogLevel("WARN")

try:
    silver = spark.read.parquet(
        f"{LAKE}/silver/transactions_clean"
    )

    done = silver.filter(
        F.col("status") == "COMPLETED"
    ).dropDuplicates(["tx_id", "status"]).cache()

    wallets = (
        done.select(F.col("payer_wallet").alias("id"))
        .union(
            done.filter("type = 'P2P'")
            .select(F.col("payee_id").alias("id"))
        )
        .distinct()
    )

    devices = done.select(
        F.col("device_id").alias("id")
    ).distinct()

    merchants = (
        spark.read.schema(m_schema)
        .option("multiLine", True)
        .json(MERCHANTS)
        .select(F.col("merchant_id").alias("id"))
        .distinct()
    )

    print("\n========== SOURCE DU GRAPHE ==========")
    print("Transactions COMPLETED :", done.count())

    print("\n========== SOMMETS POTENTIELS ==========")
    print("Wallets :", wallets.count())
    print("Devices :", devices.count())
    print("Merchants :", merchants.count())

    print("\n========== IDENTIFIANTS NULS ==========")
    nw = wallets.filter("id IS NULL").count()
    nd = devices.filter("id IS NULL").count()
    nm = merchants.filter("id IS NULL").count()

    print("Wallets NULL :", nw)
    print("Devices NULL :", nd)
    print("Merchants NULL :", nm)

    print("\n========== COLLISIONS IDENTIFIANTS ==========")
    c1 = wallets.join(devices, "id").count()
    c2 = wallets.join(merchants, "id").count()
    c3 = devices.join(merchants, "id").count()

    print("Wallet / Device :", c1)
    print("Wallet / Merchant :", c2)
    print("Device / Merchant :", c3)

    print("\n========== COMMERÇANTS INCONNUS ==========")
    unknown = (
        done.filter("type = 'P2M'")
        .select(F.col("payee_id").alias("id"))
        .join(merchants, "id", "left_anti")
        .count()
    )

    print("Paiements sans commerçant connu :", unknown)

    assert nw + nd + nm == 0
    assert c1 + c2 + c3 == 0
    assert unknown == 0

    print("\nRESULTAT GLOBAL : SUCCESS")

finally:
    spark.stop()
