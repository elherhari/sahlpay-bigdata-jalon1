#!/usr/bin/env python3
"""Producteur de TEST (même schéma que producer.py du prof) : Kafka ou fichier JSONL.
 - ~5 % d'événements en retard (1 à 15 min), ~2 % de doublons (même tx_id + même status)
 - scénarios de fraude injectés (identifiants connus, écrits dans ground_truth.json) :
     appareil partagé, transferts circulaires A->B->C->A, compte collecteur
 - 1 événement "TX-LATE-n" volontairement en retard de 15 min toutes les 60 s (démo watermark)
Usage :  python3 producer_test.py --mode kafka --rate 20 [--duration 600] [--time-factor 1]
         python3 producer_test.py --mode file --n 50000"""
import argparse, json, random, time, uuid
from datetime import datetime, timedelta, timezone

CITIES = ["Rabat", "Casablanca", "Marrakech", "Fes", "Tanger", "Agadir", "Meknes", "Oujda"]
FMT = "%Y-%m-%dT%H:%M:%SZ"
TRUTH = {"shared_device": ["D-FRAUD-001"],
         "circular_transfer": ["W-CYC-A>W-CYC-B>W-CYC-C"],
         "collector_account": ["W-COLL-001"]}

class Gen:
    def __init__(self, seed=7):
        random.seed(seed); self.n = 0; self.tx = 0; self.run_id = uuid.uuid4().hex
    def ev(self, t, payer, payee, typ, dev, status, amount, city=None, channel=None, txid=None):
        return {"tx_id": txid, "type": typ, "payer_wallet": payer, "payee_id": payee, "device_id": dev,
                "city": city or random.choice(CITIES), "channel": channel or random.choice(["APP", "QR", "USSD"]),
                "status": status, "amount_mad": round(amount, 2), "event_time": t.strftime(FMT)}
    def next_id(self):
        self.tx += 1; return f"TX-{self.run_id}-{self.tx:08d}"
    def normal(self, now):
        p2m = random.random() < 0.75
        payer = f"W-{random.randint(10000, 13000)}"
        payee = f"M-{random.randint(1, 300):03d}" if p2m else f"W-{random.randint(10000, 13000)}"
        dev = f"D-{random.randint(0, 2**24):06x}"
        amount = random.choice([random.uniform(5, 49), random.uniform(50, 2000), random.uniform(2001, 6000)]) \
            if random.random() < 0.3 else random.uniform(20, 600)
        path = random.choices([["INITIATED", "AUTHORIZED", "COMPLETED"], ["INITIATED", "REJECTED"],
                               ["INITIATED", "AUTHORIZED", "COMPLETED", "REVERSED"]], [80, 15, 5])[0]
        txid = self.next_id(); city = random.choice(CITIES); ch = random.choice(["APP", "QR", "USSD"])
        return [self.ev(now + timedelta(seconds=i), payer, payee, "P2M" if p2m else "P2P", dev, s, amount, city, ch, txid)
                for i, s in enumerate(path)]
    def fraud(self, now):
        out = []
        for i in range(1, 13):                                    # appareil partagé par 12 comptes
            out.append(self.ev(now, f"W-SH-{i:03d}", f"M-{random.randint(1, 300):03d}", "P2M", "D-FRAUD-001",
                               "COMPLETED", random.uniform(30, 300), txid=self.next_id()))
        for a, b in [("W-CYC-A", "W-CYC-B"), ("W-CYC-B", "W-CYC-C"), ("W-CYC-C", "W-CYC-A")]:   # cycle
            out.append(self.ev(now, a, b, "P2P", f"D-{a[-1].lower()}0001", "COMPLETED", 1000, txid=self.next_id()))
        for i in range(1, 26):                                    # collecteur : 25 petits virements
            out.append(self.ev(now, f"W-SND-{i:03d}", "W-COLL-001", "P2P", f"D-snd{i:03d}", "COMPLETED",
                               random.uniform(20, 80), txid=self.next_id()))
        return out

def stream(args):
    g = Gen(); start = time.time(); n = 0; sim0 = datetime.now(timezone.utc)
    def simnow():
        return sim0 + timedelta(seconds=(time.time() - start) * args.time_factor)
    next_late = start + 60; next_fraud = 0
    while True:
        if args.mode == "file":
            now = sim0 + timedelta(seconds=n * 3)
            if n >= args.n: return
        else:
            now = simnow()
            if args.duration and time.time() - start > args.duration: return
        batch = []
        if n >= next_fraud:
            batch += g.fraud(now); next_fraud = n + (args.fraud_every or 4000)
        batch += g.normal(now)
        if args.mode == "kafka" and time.time() >= next_late:
            next_late += 60
            batch.append(g.ev(now - timedelta(minutes=15), "W-LATE", "M-001", "P2M", "D-late", "COMPLETED", 99,
                              txid=f"TX-LATE-{g.run_id}-{int(time.time())}"))
        out = []
        for e in batch:
            if random.random() < 0.05 and not e["tx_id"].startswith("TX-LATE"):
                t = datetime.strptime(e["event_time"], FMT) - timedelta(minutes=random.uniform(1, 15))
                e = dict(e, event_time=t.strftime(FMT))
            out.append(e)
            if random.random() < 0.02: out.append(dict(e))                      # doublon
        for e in out:
            yield e; n += 1
            if args.mode == "kafka" and args.rate: time.sleep(1.0 / args.rate)
            if args.mode == "file" and n >= args.n: return

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["kafka", "file"], default="kafka")
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--duration", type=int, default=0)
    ap.add_argument("--time-factor", type=float, default=1.0, help="accélère l'horloge des event_time (démo fenêtres)")
    ap.add_argument("--fraud-every", type=int, default=0)
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--out", default="transactions_history.jsonl")
    args = ap.parse_args()
    json.dump(TRUTH, open("ground_truth.json", "w"), indent=1)
    if args.mode == "file":
        with open(args.out, "w") as f:
            c = 0
            for e in stream(args): f.write(json.dumps(e) + "\n"); c += 1
        print(f"OK : {args.out} ({c} lignes) + ground_truth.json")
    else:
        from kafka import KafkaProducer
        p = KafkaProducer(bootstrap_servers=args.bootstrap, value_serializer=lambda v: json.dumps(v).encode(),
                          key_serializer=lambda k: k.encode())
        c = 0
        try:
            for e in stream(args):
                p.send(args.topic, key=e["tx_id"], value=e); c += 1
                if c % 200 == 0: print(f"{c} événements envoyés", flush=True)
        except KeyboardInterrupt:
            pass
        p.flush(); print(f"Terminé : {c} événements envoyés")
