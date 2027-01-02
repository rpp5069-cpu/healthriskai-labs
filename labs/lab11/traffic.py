"""Lab 11: send traffic to the prediction API so the monitor has something to measure.

Run from the repository folder, with the serve and monitor profiles on:
    docker compose exec api python labs/lab11/traffic.py                       # 2 minutes of normal traffic
    docker compose exec api python labs/lab11/traffic.py --bad-share 0.2       # 20% invalid requests (422)
    docker compose exec api python labs/lab11/traffic.py --wrong-key 10        # 10 requests with a wrong API key (401)

Each request asks for predictions for a few real rows from the Lab 7 test months. Invalid requests send a negative
visit count, which the API rejects. Requests go one after another, about 4 a second, so the API is not stressed.
"""
import argparse
import os
import random
import sys
import time

import pandas as pd
import requests

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lab07"))
import contract  # noqa: E402

API = os.environ.get("HEALTHRISKAI_API", "http://localhost:8000")
KEY = os.environ.get("HEALTHRISKAI_API_KEY", "lab10-local-key")
INTS = ["visits", "visits_lag_1", "visits_lag_2", "visits_lag_12"]


def item(row):
    out = {"product": row["product"], "payer_group": row["payer_group"]}
    for c in contract.FEATURES:
        v = row[c]
        out[c] = None if pd.isna(v) else (int(v) if c in INTS else float(v))
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--minutes", type=float, default=2, help="how long to send traffic (default 2)")
    p.add_argument("--bad-share", type=float, default=0.0, help="share of requests made invalid on purpose (0 to 1)")
    p.add_argument("--wrong-key", type=int, default=0, help="send this many requests with a wrong API key, then stop")
    args = p.parse_args()
    df = pd.read_csv(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", contract.LOCAL_FEATURES))
    rows = [item(r) for _, r in df[df["split"] == "test"].head(200).iterrows()]

    if args.wrong_key:
        codes = [requests.post(f"{API}/predict", json={"series": rows[:1]}, headers={"X-API-Key": "wrong-key"},
                               timeout=10).status_code for _ in range(args.wrong_key)]
        print(f"Sent {len(codes)} requests with a wrong API key. Status codes: {sorted(set(codes))}")
        return

    random.seed(11)
    end, counts = time.time() + args.minutes * 60, {}
    while time.time() < end:
        batch = random.sample(rows, 5)
        if random.random() < args.bad_share:
            batch = [dict(batch[0], visits=-1)] + batch[1:]
        r = requests.post(f"{API}/predict", json={"series": batch}, headers={"X-API-Key": KEY}, timeout=10)
        counts[r.status_code] = counts.get(r.status_code, 0) + 1
        time.sleep(0.25)
    total = sum(counts.values())
    print(f"Sent {total} /predict requests in {args.minutes:g} minutes. Status codes: "
          + ", ".join(f"{k}: {v}" for k, v in sorted(counts.items())))


if __name__ == "__main__":
    main()
