"""PARTIE 2 : Traitement batch avec SparkCore (RDD)."""
import json
from operator import add
from common import get_spark, timed, HISTORY

spark = get_spark("SahlPay-Part2-RDD")
sc = spark.sparkContext

def run():
    raw = sc.textFile(HISTORY)                                   # 1) chargement
    tx = raw.map(json.loads)                                     #    parsing
    completed = tx.filter(lambda t: t["status"] == "COMPLETED").cache()   # 2)

    # 3) total encaissé par ville
    total_city = completed.map(lambda t: (t["city"], t["amount_mad"])).reduceByKey(add)

    # 4) moyenne par ville : (somme, nombre) en un seul passage
    sum_cnt = (completed.map(lambda t: (t["city"], (t["amount_mad"], 1)))
                        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))
    avg_city = sum_cnt.mapValues(lambda s: s[0] / s[1])

    print("\n=== Montant total par ville ===")
    for c, v in sorted(total_city.collect(), key=lambda x: -x[1]):
        print(f"{c:15s} {v:15,.2f} MAD")
    print("\n=== Montant moyen par ville ===")
    for c, v in sorted(avg_city.collect(), key=lambda x: -x[1]):
        print(f"{c:15s} {v:12,.2f} MAD")

    # 5) top 5 commerçants (paiements P2M validés)
    top5 = (completed.filter(lambda t: t["type"] == "P2M")
                     .map(lambda t: (t["payee_id"], 1))
                     .reduceByKey(add)
                     .takeOrdered(5, key=lambda x: -x[1]))
    print("\n=== Top 5 commerçants (nb de paiements validés) ===")
    for m, n in top5:
        print(m, n)

    # 6) lineage
    print("\n=== Lineage (toDebugString) ===")
    print(total_city.toDebugString().decode())

_, dt = timed("Partie 2 RDD", run)

input("\nAppuyez sur Entrée pour fermer l'application Spark...")
spark.stop()
