"""Générateur de données DE TEST (même format que l'énoncé) pour avancer sans producer.py.
Usage : python3 scripts/generate_test_data.py   -> crée transactions_history.jsonl (50 000 lignes) + merchants.json (300 lignes)
A REMPLACER par les vrais fichiers du prof dès qu'ils arrivent."""
import json, random, uuid
from datetime import datetime, timedelta, timezone

random.seed(42)
CITIES = ["Rabat", "Casablanca", "Marrakech", "Fes", "Tanger", "Agadir", "Meknes", "Oujda"]
CATS = ["epicerie", "carburant", "telecom", "restauration", "pharmacie", "e-commerce"]
N, N_MERCH, N_WALLETS = 50000, 300, 2000

merchants = [{"merchant_id": f"M-{i:03d}", "name": f"Commerce {i}", "city": random.choice(CITIES),
              "category": random.choice(CATS), "latitude": round(random.uniform(30, 35), 5),
              "longitude": round(random.uniform(-9.5, -2), 5)} for i in range(1, N_MERCH + 1)]
json.dump(merchants, open("merchants.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)

start = datetime(2026, 11, 15, 8, 0, tzinfo=timezone.utc)
statuses = ["COMPLETED"] * 80 + ["REJECTED"] * 8 + ["AUTHORIZED"] * 5 + ["INITIATED"] * 5 + ["REVERSED"] * 2
rows = []
for i in range(1, N + 1):
    p2m = random.random() < 0.75
    amount = round(random.choice([random.uniform(5, 49), random.uniform(50, 2000), random.uniform(2001, 8000)]
                                 if random.random() < 0.3 else [random.uniform(20, 600)]), 2)
    rows.append({
        "tx_id": f"TX-{i:08d}", "type": "P2M" if p2m else "P2P",
        "payer_wallet": f"W-{random.randint(10000, 10000 + N_WALLETS)}",
        "payee_id": random.choice(merchants)["merchant_id"] if p2m else f"W-{random.randint(10000, 10000 + N_WALLETS)}",
        "device_id": f"D-{uuid.uuid4().hex[:6]}", "city": random.choice(CITIES),
        "channel": random.choice(["APP", "QR", "USSD"]), "status": random.choice(statuses),
        "amount_mad": amount,
        "event_time": (start + timedelta(seconds=i * 3 + random.randint(0, 900))).strftime("%Y-%m-%dT%H:%M:%SZ"),
    })
rows += random.sample(rows, int(N * 0.02))      # ~2 % de doublons
random.shuffle(rows)
with open("transactions_history.jsonl", "w", encoding="utf-8") as f:
    for r in rows[:N]:
        f.write(json.dumps(r) + "\n")
print("OK : transactions_history.jsonl (%d lignes) + merchants.json (%d lignes)" % (N, N_MERCH))