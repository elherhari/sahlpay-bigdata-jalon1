# SahlPay – Jalon 1 (Parties 1, 2, 3 : batch)

Versions : Spark 3.5.3 (Python 3), hadoop-aws 3.3.4, Kafka 3.7 (KRaft), MinIO latest, Docker Compose v2.

## Lancement
```bash
docker compose up -d --build
# Spark Master UI : http://localhost:8080   | MinIO : http://localhost:9001 (minioadmin/minioadmin)
# Jupyter : http://localhost:8888           | Spark UI (job en cours) : http://localhost:4040
```
Le bucket `lake` et le topic `transactions` (3 partitions) sont créés automatiquement.

## Données
```bash
python producer.py --mode file --n 50000        # -> transactions_history.jsonl
docker compose exec minio-init true 2>/dev/null; \
docker run --rm --network host -v "$PWD":/w --entrypoint sh minio/mc -c \
 "mc alias set local http://localhost:9000 minioadmin minioadmin && \
  mc cp /w/transactions_history.jsonl local/lake/bronze/history/ && \
  mc cp /w/merchants.json local/lake/bronze/ref/"
```

## Exécution (dans le conteneur jupyter)
```bash
docker compose exec jupyter python scripts/part1_cluster.py
docker compose exec jupyter python scripts/part2_rdd.py
docker compose exec jupyter python scripts/part3_dataframe.py
docker run --rm --network host minio/mc ls --recursive local/lake/   # preuve Silver
```
