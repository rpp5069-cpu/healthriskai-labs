"""Lab 10, Part E: load test for the HealthRiskAI prediction API (Locust).

Run from the repository folder, with the api container running:
    docker compose exec mlflow locust -f labs/lab10/locustfile.py --headless --users 50 --spawn-rate 10 \
        --run-time 60s --host http://api:8000 --csv data/serving/load --only-summary

Each simulated user is a planning dashboard that asks for predictions every 0.5 to 1.5 seconds:
  - most requests ask for one product and payer group (a user opening one series)
  - some ask for 20 at once (a dashboard page)
  - a few send a bad request (a negative visit count), which the API must reject with 422
The rows come from the test months of the Lab 7 feature table, so the predictions are realistic.
"""
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lab08"))
import pandas as pd  # noqa: E402
from locust import HttpUser, between, task  # noqa: E402

import models  # noqa: E402
from models import contract  # noqa: E402

API_KEY = os.environ.get("HEALTHRISKAI_API_KEY", "lab10-local-key")
_, test = models.split(models.load_features())
INTS = ["visits", "visits_lag_1", "visits_lag_2", "visits_lag_12"]


def as_payload(row):
    item = {"product": row["product"], "payer_group": row["payer_group"]}
    for c in contract.FEATURES:
        v = row[c]
        item[c] = None if pd.isna(v) else (int(v) if c in INTS else float(v))
    return item


ROWS = [as_payload(r) for _, r in test.iterrows()]


class PlanningDashboard(HttpUser):
    wait_time = between(0.5, 1.5)
    headers = {"X-API-Key": API_KEY}

    @task(16)
    def one_series(self):
        self.client.post("/predict", json={"series": [random.choice(ROWS)]}, headers=self.headers,
                         name="/predict (1 row)")

    @task(3)
    def dashboard_page(self):
        self.client.post("/predict", json={"series": random.sample(ROWS, 20)}, headers=self.headers,
                         name="/predict (20 rows)")

    @task(1)
    def bad_request(self):
        bad = dict(random.choice(ROWS), visits=-5)
        with self.client.post("/predict", json={"series": [bad]}, headers=self.headers, catch_response=True,
                              name="/predict (invalid, expect 422)") as r:
            if r.status_code == 422:
                r.success()
            else:
                r.failure(f"expected 422, got {r.status_code}")
