"""Lab 9, Part F: test the retraining pipeline for reliability.

Run from the repository folder after running the pipeline on at least one batch:
    docker compose exec mlflow python labs/lab09/test_pipeline.py

The tests run the pipeline in dry-run mode, so they change nothing in the registry:
  - Reproducibility: the same batch run twice gives identical predictions (same fingerprint).
  - Drift alert: a batch with a simulated shift is flagged, and promotion is blocked.
  - No false alarm: the same batch without the shift raises no drift.
  - Registry: both models have a @champion and a @challenger, and each challenger records its decision.
  - Audit trail: the lineage log has pipeline entries, and the alert log has the drift alert.
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pandas as pd  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

import pipeline  # noqa: E402
from pipeline import contract, models  # noqa: E402

BATCH = pd.Timestamp("2026-01-01")
client = MlflowClient()
df = models.load_features()
champions_before = {n: pipeline.alias_version(client, n, pipeline.CHAMPION) for n in
                    (models.FORECASTER, models.CLASSIFIER)}
if any(v is None for v in champions_before.values()):
    raise SystemExit("Run the pipeline on at least one batch first (Part D).")

print("Running the pipeline three times in dry-run mode (about 30 seconds)...")
first = pipeline.run(BATCH, dry_run=True, df=df, quiet=True)
second = pipeline.run(BATCH, dry_run=True, df=df, quiet=True)
shifted = pipeline.run(BATCH, shift=True, dry_run=True, df=df, quiet=True)
champions_after = {n: pipeline.alias_version(client, n, pipeline.CHAMPION) for n in champions_before}

challengers = {n: pipeline.alias_version(client, n, pipeline.CHALLENGER) for n in champions_before}
steps, alerts = [], []
if os.path.exists(contract.LINEAGE_LOG):
    with open(contract.LINEAGE_LOG, encoding="utf-8") as f:
        steps = [e for e in map(json.loads, f) if e.get("lab") == "lab09"]
if os.path.exists(pipeline.ALERTS):
    with open(pipeline.ALERTS, encoding="utf-8") as f:
        alerts = [json.loads(line) for line in f]

checks = [
    (f"Reproducible: same batch, same fingerprint ({first['fingerprint']} = {second['fingerprint']})",
     first["fingerprint"] == second["fingerprint"]),
    (f"No false alarm: {BATCH:%Y-%m} without the shift has no drift", not first["drifted"]),
    (f"Drift alert: the shifted batch is flagged ({', '.join(shifted['drifted']) or 'nothing'})",
     bool(shifted["drifted"])),
    ("Promotion is blocked for both models when drift is found",
     all(d.startswith("BLOCKED") for d in shifted["decisions"].values())),
    ("Dry runs leave @champion unchanged",
     all(champions_before[n].version == champions_after[n].version for n in champions_before)),
    ("Both models have a @champion and a @challenger version",
     all(champions_after.values()) and all(challengers.values())),
    ("Each challenger version records its batch and decision",
     all(v is not None and {"batch_month", "decision"} <= set(v.tags) for v in challengers.values())),
    (f"Lineage log has {len(steps)} pipeline run(s)", len(steps) > 0),
    ("Alert log has a drift alert with the blocked promotion",
     any(a.get("action") == "promotion blocked" and a.get("drifted") for a in alerts)),
]
print("\n================== Lab 9: pipeline reliability tests ==================")
for text, ok in checks:
    print(f"  {text:<72} {'PASS' if ok else 'FAIL'}")
print("------------------------------------------------------------------------")
print(f"  @champion: DemandForecaster v{champions_after[models.FORECASTER].version}, "
      f"GrowthClassifier v{champions_after[models.CLASSIFIER].version}")
print(f"Result: {'ALL CHECKS PASS' if all(ok for _, ok in checks) else 'SOME CHECKS FAILED'}")
print("========================================================================\n")
if not all(ok for _, ok in checks):
    raise SystemExit(1)
