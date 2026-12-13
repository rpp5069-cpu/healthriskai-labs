"""Lab 10, Part D: test the prediction API for correctness, security, and auditability.

Run from the repository folder, with the api container running:
    docker compose exec mlflow python labs/lab10/test_service.py

  - The API is up and serves the @champion versions in the registry.
  - Security: a request without the API key is refused (401).
  - Validation: a negative visit count, an unknown payer group, and an extra field such as patient_id are rejected (422).
  - Consistency: the API's predictions for six fixed test rows match the registered models loaded directly.
  - Small cells: a series under 11 visits a month gets a forecast but no growth probability.
  - Zero-downtime update: /admin/reload loads the current @champion while the API keeps answering.
  - Audit: every request is in the audit log with its status and latency, and no feature values.
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lab08"))
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

import models  # noqa: E402
from models import contract  # noqa: E402

API = os.environ.get("HEALTHRISKAI_API", "http://api:8000")
KEY = {"X-API-Key": os.environ.get("HEALTHRISKAI_API_KEY", "lab10-local-key")}
AUDIT_LOG = os.environ.get("HEALTHRISKAI_AUDIT_LOG", "data/serving/requests.jsonl")
INTS = ["visits", "visits_lag_1", "visits_lag_2", "visits_lag_12"]


def payload(row):
    item = {"product": row["product"], "payer_group": row["payer_group"]}
    for c in contract.FEATURES:
        v = row[c]
        item[c] = None if pd.isna(v) else (int(v) if c in INTS else float(v))
    return item


_, test = models.split(models.load_features())
large = test[~test.small_cell_flag].sort_values(["product", "payer_group", "target_month"]).head(6)
small_row = test[test.small_cell_flag].iloc[0]
checks = []

health = requests.get(f"{API}/health", timeout=10).json()
client = MlflowClient()
champ = {n.split("-")[1]: int(client.get_model_version_by_alias(n, "champion").version)
         for n in (models.FORECASTER, models.CLASSIFIER)}
serving = {k: v["version"] for k, v in health["models"].items()}
checks.append((f"API is up and serves the @champion versions ({serving})", serving == champ))

r = requests.post(f"{API}/predict", json={"series": [payload(large.iloc[0])]}, timeout=10)
checks.append((f"Request without the API key is refused ({r.status_code})", r.status_code == 401))
for label, change in (("negative visit count", {"visits": -5}), ("payer group of CASH", {"payer_group": "CASH"}),
                      ("patient_id field", {"patient_id": "P000123"})):
    bad = dict(payload(large.iloc[0]), **change)
    r = requests.post(f"{API}/predict", json={"series": [bad]}, headers=KEY, timeout=10)
    checks.append((f"Rejects a request with a {label} ({r.status_code})", r.status_code == 422))

r = requests.post(f"{API}/predict", json={"series": [payload(x) for _, x in large.iterrows()]}, headers=KEY,
                  timeout=30).json()
api_f = np.array([p["forecast_visits"] for p in r["predictions"]])
api_p = np.array([p["growth_probability"] for p in r["predictions"]])
direct_f = models.score(mlflow.pyfunc.load_model(f"models:/{models.FORECASTER}@champion"), large)
direct_p = models.score(mlflow.pyfunc.load_model(f"models:/{models.CLASSIFIER}@champion"), large)
checks.append(("Predictions for 6 fixed rows match the registered models",
               np.allclose(api_f, np.round(direct_f, 1), atol=0.11) and np.allclose(api_p, direct_p, atol=1e-4)))

r = requests.post(f"{API}/predict", json={"series": [payload(small_row)]}, headers=KEY, timeout=10).json()
p = r["predictions"][0]
checks.append(("A small cell gets a forecast but no growth probability",
               p["small_cell"] and p["growth_probability"] is None and p["forecast_visits"] >= 0))

reload = requests.post(f"{API}/admin/reload", headers=KEY, timeout=120).json()
during = requests.get(f"{API}/health", timeout=10).status_code
after = {k: v["version"] for k, v in reload["after"].items()}
checks.append((f"Reload keeps the API answering and serves @champion ({after})",
               during == 200 and after == champ))

reload_id = requests.get(f"{API}/stats", headers=KEY, timeout=10).headers.get("X-Request-ID", "")
entries, unreadable = [], 0
for _ in range(30):                     # the API copies new lines into the audit log a few times a second
    time.sleep(0.5)
    entries, unreadable = [], 0
    with open(AUDIT_LOG, encoding="utf-8") as f:
        for line in f:
            try:
                entries.append(json.loads(line))
            except ValueError:
                unreadable += 1
    if any(e.get("request_id") == reload_id for e in entries[-20:]):
        break
recent = [e for e in entries[-20:] if e.get("path") != "/stats"][-8:]
statuses = sorted({e["status"] for e in recent})
no_values = all(not ({"visits", "product", "patient_id"} & set(e)) for e in entries)
checks.append((f"Audit log records each request ({len(entries):,} lines; statuses {statuses})",
               {200, 401, 422} <= set(statuses) and all("latency_ms" in e for e in recent)))
checks.append((f"Every audit log line is readable ({unreadable} unreadable)", unreadable == 0))
checks.append(("Audit log holds no feature values or identifiers", no_values))

stats = requests.get(f"{API}/stats", headers=KEY, timeout=10).json()
print("\n================ Lab 10: prediction API tests ================")
for text, ok in checks:
    print(f"  {text:<66} {'PASS' if ok else 'FAIL'}")
print("----------------------------------------------------------------")
print(f"  Example: {large.iloc[0]['product']} ({large.iloc[0]['payer_group']}), forecast "
      f"{api_f[0]:,.0f} visits, growth probability {api_p[0]:.2f}")
print(f"  Since start: {stats['requests']:,} requests, p95 latency {stats['latency_ms']['p95']} ms")
print(f"Result: {'ALL CHECKS PASS' if all(ok for _, ok in checks) else 'SOME CHECKS FAILED'}")
print("================================================================\n")
if not all(ok for _, ok in checks):
    raise SystemExit(1)
