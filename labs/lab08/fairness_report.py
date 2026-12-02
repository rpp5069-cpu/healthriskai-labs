"""Lab 8, Part E: check whether the baseline models are equally accurate for every payer group.

Run from the repository folder after train_models.py:
    docker compose exec mlflow python labs/lab08/fairness_report.py          # add --source mongo for Option 2

Loads both models from the MLflow Model Registry (alias "baseline"), scores the test months, and uses Evidently to
compute the metrics for each payer group and, for the forecaster, for small and large series. A group is flagged when
  - the forecaster's WAPE is more than 5 percentage points above its overall WAPE, or
  - the classifier's recall (share of real high-growth rows it catches) is more than 10 points below its overall recall.
Writes Evidently HTML reports to data/reports and logs everything to MLflow as a "fairness-audit" run.
"""
import argparse
import logging
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import warnings  # noqa: E402

import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from evidently import BinaryClassification, DataDefinition, Dataset, Regression, Report  # noqa: E402
from evidently.presets import ClassificationPreset, RegressionPreset  # noqa: E402

import models  # noqa: E402
from models import contract  # noqa: E402

logging.getLogger("mlflow").setLevel(logging.ERROR)

warnings.filterwarnings("ignore")
p = argparse.ArgumentParser()
p.add_argument("--source", choices=["file", "mongo"], default="file")
args = p.parse_args()
started = time.time()
REPORTS = os.environ.get("HEALTHRISKAI_REPORTS", "data/reports")
os.makedirs(REPORTS, exist_ok=True)
WAPE_GAP, RECALL_GAP, LARGE = 0.05, 0.10, 1000

forecaster = mlflow.pyfunc.load_model(f"models:/{models.FORECASTER}@{models.ALIAS}")
classifier = mlflow.pyfunc.load_model(f"models:/{models.CLASSIFIER}@{models.ALIAS}")
_, test = models.split(models.load_features(args.source))
test["forecast"] = forecaster.predict(test[models.INPUT_COLUMNS]).to_numpy()
test["size"] = np.where(test["visits_avg_3"] >= LARGE, f"large ({LARGE:,}+ a month)", f"small (under {LARGE:,})")
test_c = models.labeled(test)
test_c["probability"] = classifier.predict(test_c[models.INPUT_COLUMNS]).to_numpy()
test_c["flagged"] = (test_c["probability"] >= 0.5).astype(int)

reg_def = DataDefinition(numerical_columns=[contract.TARGET_FORECAST, "forecast"], categorical_columns=["payer_group"],
                         regression=[Regression(target=contract.TARGET_FORECAST, prediction="forecast")])
cls_def = DataDefinition(numerical_columns=["probability"], categorical_columns=["payer_group"],
                         classification=[BinaryClassification(target=contract.TARGET_GROWTH,
                                                              prediction_probas="probability", pos_label=1)])


def evidently(df, definition, preset):
    snap = Report([preset]).run(current_data=Dataset.from_pandas(df, data_definition=definition))
    values = {}
    for m in snap.dict()["metrics"]:
        name = m["metric_name"].split("(")[0]
        v = m["value"]
        values[name] = v["mean"] if isinstance(v, dict) and "mean" in v else v
    return snap, values


def forecaster_row(name, df):
    _, v = evidently(df, reg_def, RegressionPreset())
    y = df[contract.TARGET_FORECAST]
    return {"group": name, "rows": len(df), "visits": int(y.sum()),
            "wape": float(np.abs(df["forecast"] - y).sum() / y.sum()),
            "naive_wape": float(np.abs(df["visits"] - y).sum() / y.sum()),
            "mae": v["MAE"], "rmse": v["RMSE"], "bias": v["MeanError"]}


def classifier_row(name, df):
    _, v = evidently(df.astype({contract.TARGET_GROWTH: int}), cls_def, ClassificationPreset())
    return {"group": name, "rows": len(df), "high_growth": int(df[contract.TARGET_GROWTH].sum()),
            "auc_roc": v.get("RocAuc"), "recall": v["Recall"], "precision": v["Precision"]}


# ---------- Overall reports (saved as HTML) ----------
snap, _ = evidently(test, reg_def, RegressionPreset())
snap.save_html(os.path.join(REPORTS, "forecaster_report.html"))
snap, _ = evidently(test_c.astype({contract.TARGET_GROWTH: int}), cls_def, ClassificationPreset())
snap.save_html(os.path.join(REPORTS, "classifier_report.html"))

# ---------- Subgroup tables ----------
f_rows = [forecaster_row("ALL", test)]
f_rows += [forecaster_row(g, test[test.payer_group == g]) for g in contract.PAYER_GROUPS]
f_rows += [forecaster_row(s, test[test["size"] == s]) for s in sorted(test["size"].unique())]
f = pd.DataFrame(f_rows)
f["flag"] = np.where(f["wape"] > f.loc[0, "wape"] + WAPE_GAP, "GAP", "")

c_rows = [classifier_row("ALL", test_c)]
c_rows += [classifier_row(g, test_c[test_c.payer_group == g]) for g in contract.PAYER_GROUPS]
c = pd.DataFrame(c_rows)
c["flag"] = np.where(c["recall"] < c.loc[0, "recall"] - RECALL_GAP, "GAP", "")
f.to_csv(os.path.join(REPORTS, "fairness_forecaster.csv"), index=False)
c.to_csv(os.path.join(REPORTS, "fairness_classifier.csv"), index=False)

mlflow.set_experiment(models.EXPERIMENT)
with mlflow.start_run(run_name="fairness-audit"):
    mlflow.set_tags({"track": "fairness audit", "feature_source": args.source, "sprint": "2"})
    for _, r in f.iterrows():
        mlflow.log_metric(f"wape_{r.group.split(' ')[0].lower()}", r.wape)
    for _, r in c.iloc[1:].iterrows():
        mlflow.log_metric(f"recall_{r.group.lower()}", r.recall)
    mlflow.log_artifacts(REPORTS, "evidently")

print("\n============== Lab 8: fairness check by payer group (test months) ==============")
print("Demand forecaster                     rows      visits    WAPE  naive    bias  flag")
for _, r in f.iterrows():
    if r.group == f"large ({LARGE:,}+ a month)":
        print("  by series size")
    print(f"  {r.group:<30} {r.rows:>7,} {r.visits:>11,}  {r.wape:6.1%} {r.naive_wape:6.1%} {r.bias:+7.1f}  {r.flag}")
print("High-growth classifier                rows  high growth  AUC-ROC  recall  precision  flag")
for _, r in c.iterrows():
    auc = "  n/a" if r.auc_roc is None or pd.isna(r.auc_roc) else f"{r.auc_roc:.3f}"
    print(f"  {r.group:<30} {r.rows:>7,} {r.high_growth:>12,}    {auc}    {r.recall:.2f}       {r.precision:.2f}  "
          f"{r.flag}")
print("----------------------------------------------------------------------------------")
print(f"Flags: WAPE more than {WAPE_GAP * 100:.0f} points above overall; recall more than {RECALL_GAP * 100:.0f} points "
      f"below overall. Flagged groups: {int((f.flag != '').sum() + (c.flag != '').sum())}")
print(f"Evidently reports and tables saved in {REPORTS} and logged to MLflow (run fairness-audit)")
print("==================================================================================\n")

contract.log_lineage("lab08", "fairness_report", [f"models:/{models.FORECASTER}@{models.ALIAS}",
                                                  f"models:/{models.CLASSIFIER}@{models.ALIAS}"],
                     [REPORTS], len(test), len(f) + len(c), started)
