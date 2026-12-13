"""Lab 10, Part E: summarize the Locust load test against the Sprint 3 serving targets.

Run from the repository folder after the load test:
    docker compose exec mlflow python labs/lab10/load_report.py

Reads data/serving/load_stats.csv (written by Locust) and checks three targets for the whole test:
  - median (p50) latency under 50 ms
  - 95th-percentile (p95) latency under 150 ms
  - no failed requests (the deliberately invalid requests count as passed when the API rejects them with 422)
"""
import os
import sys

import pandas as pd

STATS = os.environ.get("HEALTHRISKAI_LOAD_STATS", "data/serving/load_stats.csv")
P50_TARGET, P95_TARGET = 50, 150

if not os.path.exists(STATS):
    sys.exit(f"{STATS} not found: run the Locust load test first (Part E1).")
s = pd.read_csv(STATS)
total = s[s["Name"] == "Aggregated"].iloc[0]
rows = s[s["Name"] != "Aggregated"]

print("\n=================== Lab 10: load test summary (Locust) ===================")
print(f"  {'request':<34}{'count':>8}{'failed':>8}{'p50 ms':>9}{'p95 ms':>9}{'max ms':>9}")
for _, r in rows.iterrows():
    print(f"  {r['Name']:<34}{int(r['Request Count']):>8,}{int(r['Failure Count']):>8}"
          f"{r['50%']:>9.0f}{r['95%']:>9.0f}{r['Max Response Time']:>9.0f}")
print(f"  {'All requests':<34}{int(total['Request Count']):>8,}{int(total['Failure Count']):>8}"
      f"{total['50%']:>9.0f}{total['95%']:>9.0f}{total['Max Response Time']:>9.0f}")
print(f"  Throughput: {total['Requests/s']:.1f} requests per second")
print("----------------------------------------------------------------------------")
failure_rate = total["Failure Count"] / max(total["Request Count"], 1)
checks = [(f"p50 latency under {P50_TARGET} ms ({total['50%']:.0f} ms)", total["50%"] < P50_TARGET),
          (f"p95 latency under {P95_TARGET} ms ({total['95%']:.0f} ms)", total["95%"] < P95_TARGET),
          (f"no failed requests ({failure_rate:.2%})", total["Failure Count"] == 0)]
for text, ok in checks:
    print(f"Check  {text:<60} {'PASS' if ok else 'FAIL'}")
print("============================================================================\n")
if not all(ok for _, ok in checks):
    raise SystemExit(1)
