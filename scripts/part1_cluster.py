import time
from common import get_spark

spark = get_spark("SahlPay-Part1")
sc = spark.sparkContext

sc.parallelize(range(100), 4).count()
for _ in range(30):
    if sc.defaultParallelism >= 4:
        break
    time.sleep(1)

print("Version Spark        :", spark.version)
print("Master               :", sc.master)
print("appName              :", sc.appName)
print("defaultParallelism   :", sc.defaultParallelism)
input("Capture la sortie + http://localhost:8080 puis appuie sur Entrée pour fermer...")