"""Lab 8, Part D: train, track, and register the two Sprint 2 baseline models.

Run from the repository folder (the ml profile must be on):
    docker compose exec mlflow python labs/lab08/train_models.py
    docker compose exec mlflow python labs/lab08/train_models.py --source mongo     # Option 2
    docker compose exec mlflow python labs/lab08/train_models.py --max-depth 5 --run-name deeper-trees

Track A: an XGBoost demand forecaster for next month's visits, compared with two simple baselines (repeat this
month; the 3-month average). Track B: an XGBoost classifier for high-growth series (next month more than 10% above
the 3-month average). Both are logged to MLflow with their parameters, metrics, and artifacts, and registered in the
MLflow Model Registry. The alias "baseline" moves to a new version only when it meets the acceptance criterion and
beats the version that has the alias now.
"""
import argparse
import json
import logging
import os
import sys
import tempfile
import time
import warnings

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mlflow  # noqa: E402
import pandas as pd  # noqa: E402
from mlflow.models import infer_signature  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

import models  # noqa: E402
from models import contract  # noqa: E402

warnings.filterwarnings("ignore")              # library notices that don't affect the lab
logging.getLogger("mlflow").setLevel(logging.ERROR)

p = argparse.ArgumentParser()
p.add_argument("--source", choices=["file", "mongo"], default="file",
               help="file: the Lab 7 feature table on your computer (Option 1); mongo: the MongoDB views (Option 2)")
p.add_argument("--run-name", default="baseline")
p.add_argument("--n-estimators", type=int)
p.add_argument("--max-depth", type=int)
p.add_argument("--learning-rate", type=float)
args = p.parse_args()

started = time.time()
override = {k: v for k, v in {"n_estimators": args.n_estimators, "max_depth": args.max_depth,
                              "learning_rate": args.learning_rate}.items() if v is not None}
forecaster_params = {"n_estimators": 400, "max_depth": 3, "learning_rate": 0.03, "random_state": 42, **override}
classifier_params = {"n_estimators": 300, "max_depth": 3, "learning_rate": 0.05, "subsample": 0.8,
                     "colsample_bytree": 0.8, "random_state": 42, **override}

df = models.load_features(args.source)
train, test = models.split(df)
train_c, test_c = models.labeled(train), models.labeled(test)
feature_path = contract.ML_FEATURES if args.source == "file" else "mongodb://healthriskai.v_training_features"
tags = {"feature_source": args.source, "feature_path": feature_path,
        "train_target_months": f"{train.target_month.min():%Y-%m} to {train.target_month.max():%Y-%m}",
        "test_target_months": f"{test.target_month.min():%Y-%m} to {test.target_month.max():%Y-%m}",
        "data": "aggregate IQVIA NMTA visit counts; no patient identifiers", "sprint": "2"}
client = MlflowClient()
mlflow.set_experiment(models.EXPERIMENT)
code = [os.path.join(models.HERE, "models.py"), os.path.join(models.HERE, "..", "lab07", "contract.py")]


def alias_metric(name, metric):
    """The metric of the version that has the baseline alias now, or None."""
    try:
        version = client.get_model_version_by_alias(name, models.ALIAS)
    except Exception:
        return None
    return client.get_run(version.run_id).data.metrics.get(metric)


def register(model_uri, name, passed, better):
    version = mlflow.register_model(model_uri, name)
    for k, v in tags.items():
        client.set_model_version_tag(name, version.version, k, v)
    if passed and better:
        client.set_registered_model_alias(name, models.ALIAS, version.version)
    return version.version


def chart(path):
    t = test.assign(forecast=forecast, naive=models.naive(test))
    by = t.groupby("target_month")[[contract.TARGET_FORECAST, "forecast", "naive"]].sum()
    ax = by.plot(marker="o", figsize=(8, 4), title="Test months: total visits, all series")
    ax.legend(["Actual", "XGBoost forecast", "Naive (repeat this month)"])
    ax.set_xlabel("Month predicted")
    ax.set_ylabel("Visits")
    plt.tight_layout()
    plt.savefig(path)
    plt.close()


# ---------- Track A: demand forecaster ----------
with mlflow.start_run(run_name=f"forecaster-{args.run_name}") as run:
    mlflow.set_tags({**tags, "track": "A: demand forecasting"})
    mlflow.log_params({**forecaster_params, "target": contract.TARGET_FORECAST, "train_rows": len(train),
                       "test_rows": len(test)})
    fm = models.DemandForecaster(**forecaster_params).fit(train)
    forecast = fm.forecast(test)
    y = test[contract.TARGET_FORECAST]
    a = models.forecast_metrics(y, forecast)
    n = models.forecast_metrics(y, models.naive(test))
    m3 = models.forecast_metrics(y, models.three_month_average(test))
    mlflow.log_metrics({**a, **{f"naive_{k}": v for k, v in n.items()}, **{f"avg3_{k}": v for k, v in m3.items()}})
    beats_naive = a["wape"] < n["wape"]
    with tempfile.TemporaryDirectory() as d:
        chart(os.path.join(d, "forecast_vs_actual.png"))
        test.assign(forecast_visits=forecast.round(1))[
            ["product", "payer_group", "target_month", contract.TARGET_FORECAST, "forecast_visits"]
        ].to_csv(os.path.join(d, "test_forecasts.csv"), index=False)
        with open(os.path.join(d, "feature_contract.json"), "w") as f:
            json.dump(contract.describe(), f, indent=2)
        mlflow.log_artifacts(d)
    sample = test[models.INPUT_COLUMNS].head(5)
    info = mlflow.pyfunc.log_model(name="model", python_model=fm, code_paths=code, input_example=sample,
                            signature=infer_signature(sample, fm.predict(None, sample)))
    current = alias_metric(models.FORECASTER, "wape")
    fv = register(info.model_uri, models.FORECASTER, beats_naive, current is None or a["wape"] < current)
    forecaster_run = run.info.run_id

# ---------- Track B: high-growth classifier ----------
with mlflow.start_run(run_name=f"classifier-{args.run_name}") as run:
    mlflow.set_tags({**tags, "track": "B: high-growth classification"})
    mlflow.log_params({**classifier_params, "target": contract.TARGET_GROWTH, "train_rows": len(train_c),
                       "test_rows": len(test_c), "growth_threshold": contract.GROWTH_THRESHOLD})
    cm = models.GrowthClassifier(**classifier_params).fit(train_c)
    prob = cm.probability(test_c)
    c = models.class_metrics(test_c[contract.TARGET_GROWTH], prob)
    mlflow.log_metrics(c)
    meets_auc = c["auc_roc"] >= models.AUC_TARGET
    flagged = (prob >= 0.5).astype(int)
    matrix = pd.crosstab(pd.Series(test_c[contract.TARGET_GROWTH].to_numpy(), name="actual"),
                         pd.Series(flagged, name="predicted"))
    with tempfile.TemporaryDirectory() as d:
        matrix.to_csv(os.path.join(d, "confusion_matrix.csv"))
        mlflow.log_artifacts(d)
    sample = test_c[models.INPUT_COLUMNS].head(5)
    info = mlflow.pyfunc.log_model(name="model", python_model=cm, code_paths=code, input_example=sample,
                            signature=infer_signature(sample, cm.predict(None, sample)))
    current = alias_metric(models.CLASSIFIER, "auc_roc")
    cv = register(info.model_uri, models.CLASSIFIER, meets_auc, current is None or c["auc_roc"] > current)



def alias_version(name):
    try:
        return client.get_model_version_by_alias(name, models.ALIAS).version
    except Exception:
        return "none"


fa, ca = alias_version(models.FORECASTER), alias_version(models.CLASSIFIER)
print("\n================== Lab 8: Sprint 2 evaluation summary ==================")
print(f"Features: {args.source}   train {len(train):,} rows   test {len(test):,} rows "
      f"({tags['test_target_months']})")
print("Track A  Demand forecaster (next month's visits)        WAPE     MAE    RMSE")
print(f"  XGBoost forecaster                                  {a['wape']:6.1%} {a['mae']:7.1f} {a['rmse']:7.1f}")
print(f"  Naive: repeat this month                            {n['wape']:6.1%} {n['mae']:7.1f} {n['rmse']:7.1f}")
print(f"  3-month average                                     {m3['wape']:6.1%} {m3['mae']:7.1f} {m3['rmse']:7.1f}")
print(f"  Bias (mean error) {a['bias']:+.1f} visits   R2 {a['r2']:.3f}")
print(f"Track B  High-growth classifier ({len(test_c)} test rows, {c['positive_rate']:.0%} high growth)")
print(f"  AUC-ROC {c['auc_roc']:.3f}   precision {c['precision']:.2f}   recall {c['recall']:.2f}   "
      f"F1 {c['f1']:.2f}")
print("--------------------------------------------------------------------------")
print(f"Check 1  forecaster beats the naive forecast ({a['wape']:.1%} < {n['wape']:.1%}): "
      f"{'PASS' if beats_naive else 'FAIL'}")
print(f"Check 2  classifier AUC-ROC >= {models.AUC_TARGET:.2f} ({c['auc_roc']:.3f}): {'PASS' if meets_auc else 'FAIL'}")
print(f"Registered {models.FORECASTER} version {fv} (@{models.ALIAS} is version {fa})")
print(f"Registered {models.CLASSIFIER} version {cv} (@{models.ALIAS} is version {ca})")
print("==========================================================================\n")

contract.log_lineage("lab08", "train_models", [feature_path],
                     [f"models:/{models.FORECASTER}/{fv}", f"models:/{models.CLASSIFIER}/{cv}"],
                     len(df), len(test), started, forecaster_run=forecaster_run, classifier_run=run.info.run_id)
if not (beats_naive and meets_auc):
    raise SystemExit(1)
