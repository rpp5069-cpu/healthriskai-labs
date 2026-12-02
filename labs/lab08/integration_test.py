"""Lab 8, Part F, Tests 2 and 3: the registered models work end to end, and the lineage is complete.

Run from the repository folder after train_models.py:
    docker compose exec mlflow python labs/lab08/integration_test.py        # add --source mongo for Option 2

Test 2 loads both models from the MLflow Model Registry by their "baseline" alias (the way a serving app will in
Sprint 3) and scores every test row. Test 3 traces the lineage from the raw IQVIA data to the registered models.
"""
import argparse
import json
import logging
import os
import sys
import warnings

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

import models  # noqa: E402
from models import contract  # noqa: E402

logging.getLogger("mlflow").setLevel(logging.ERROR)
warnings.filterwarnings("ignore")

p = argparse.ArgumentParser()
p.add_argument("--source", choices=["file", "mongo"], default="file")
args = p.parse_args()
client = MlflowClient()
checks = []

# ---------- Test 2: batch scoring from the registry ----------
_, test = models.split(models.load_features(args.source))
fv = client.get_model_version_by_alias(models.FORECASTER, models.ALIAS)
cv = client.get_model_version_by_alias(models.CLASSIFIER, models.ALIAS)
forecaster = mlflow.pyfunc.load_model(f"models:/{models.FORECASTER}@{models.ALIAS}")
classifier = mlflow.pyfunc.load_model(f"models:/{models.CLASSIFIER}@{models.ALIAS}")
forecast = forecaster.predict(test[models.INPUT_COLUMNS]).to_numpy()
prob = classifier.predict(models.labeled(test)[models.INPUT_COLUMNS]).to_numpy()
series = test.groupby(["product", "payer_group"]).size()

checks.append((f"Forecaster v{fv.version}: one forecast per test row ({len(forecast):,} = {len(test):,})",
               len(forecast) == len(test)))
checks.append(("Forecasts are numbers of 0 or more (no blanks, none negative)",
               bool(np.isfinite(forecast).all() and (forecast >= 0).all())))
checks.append((f"Every series has a forecast for all 6 test months ({len(series)} series)",
               bool((series == 6).all())))
checks.append((f"Classifier v{cv.version}: probabilities between 0 and 1 ({len(prob):,} rows)",
               bool(np.isfinite(prob).all() and ((prob >= 0) & (prob <= 1)).all())))

# ---------- Test 3: lineage from raw data to the registry ----------
steps = set()
if os.path.exists(contract.LINEAGE_LOG):
    with open(contract.LINEAGE_LOG, encoding="utf-8") as f:
        steps = {(e["lab"], e["step"]) for e in map(json.loads, f) if e.get("lab")}
for lab, step in [("lab06", "day1_clean"), ("lab06", "day2_enrich"), ("lab07", "build_features"),
                  ("lab08", "train_models")]:
    checks.append((f"Lineage log has {lab} {step}", (lab, step) in steps))
for name, version in ((models.FORECASTER, fv), (models.CLASSIFIER, cv)):
    run = client.get_run(version.run_id)
    has_tags = all(k in version.tags for k in ("feature_path", "train_target_months", "test_target_months"))
    checks.append((f"{name.split('-')[1]} v{version.version} records its run, feature path, and time windows",
                   run.info.status == "FINISHED" and has_tags))

print("\n================ Lab 8 Tests 2 and 3: registry and lineage ================")
for text, ok in checks:
    print(f"  {text:<68} {'PASS' if ok else 'FAIL'}")
print("----------------------------------------------------------------------------")
print(f"  Feature path: {fv.tags.get('feature_path')}")
print(f"  Train months: {fv.tags.get('train_target_months')}   test months: {fv.tags.get('test_target_months')}")
print(f"Result: {'ALL CHECKS PASS' if all(ok for _, ok in checks) else 'SOME CHECKS FAILED'}")
print("============================================================================\n")
if not all(ok for _, ok in checks):
    raise SystemExit(1)
