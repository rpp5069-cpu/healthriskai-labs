"""Lab 9: the Sprint 3 retraining pipeline, run once for each new month of IQVIA data.

Run from the repository folder (the ml profile must be on):
    docker compose exec mlflow python labs/lab09/pipeline.py --batch 2025-09
    docker compose exec mlflow python labs/lab09/pipeline.py --batch 2025-10:2026-01        # several months in order
    docker compose exec mlflow python labs/lab09/pipeline.py --batch 2026-01 --simulate-shift --dry-run

Each run treats one month as the newest batch of data and goes through six steps:
  1. Ingest and validate the batch (schema, counts, no identifiers).
  2. Check the batch for data drift against the previous 12 months with Evidently.
  3. Score the batch with the current champion models (the @champion alias in the MLflow Model Registry).
  4. Train challenger models on every month before the batch, and score the batch with them.
  5. Decide: promote a challenger to @champion only if it beats the champion on the batch and no drift was found.
  6. Record everything: MLflow runs, registry versions and tags, a drift report, alerts, and the lineage log.

The first run starts @champion from the Lab 8 @baseline versions. --simulate-shift changes the batch the way a coding
change in the source data would (more visits recorded as chronic, a jump in telehealth), to test the drift alert.
--dry-run goes through every step but changes nothing in the registry.
"""
import argparse
import contextlib
import hashlib
import io
import json
import logging
import os
import sys
import tempfile
import time
import warnings

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lab08"))
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from evidently import DataDefinition, Dataset, Report  # noqa: E402
from evidently.presets import DataDriftPreset  # noqa: E402
from mlflow.models import infer_signature  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

import models  # noqa: E402
from models import contract  # noqa: E402

warnings.filterwarnings("ignore")
logging.getLogger("mlflow").setLevel(logging.ERROR)

CHAMPION = "champion"
CHALLENGER = "challenger"
FORECASTER_PARAMS = {"n_estimators": 400, "max_depth": 3, "learning_rate": 0.03, "random_state": 42}
CLASSIFIER_PARAMS = {"n_estimators": 300, "max_depth": 3, "learning_rate": 0.05, "subsample": 0.8,
                     "colsample_bytree": 0.8, "random_state": 42}
# Case-mix features: they describe who is being treated and how, and stay stable from month to month unless
# something changes in the data. (Ratios of this month to earlier months move with the seasons every month, so they
# are not monitored for drift.)
MONITORED = ["chronic_share", "telehealth_share", "series_size"]
DRIFT_P_VALUE = 0.05
REPORTS = os.environ.get("HEALTHRISKAI_REPORTS", "data/reports")
ALERTS = os.environ.get("HEALTHRISKAI_ALERTS", "data/alerts/alerts.jsonl")
CODE = [os.path.join(models.HERE, "models.py"), os.path.join(models.HERE, "..", "lab07", "contract.py")]


def banner(step, text):
    print(f"\n[Step {step}] {text}")


def month(text):
    return pd.Timestamp(f"{text}-01")


def batch_months(spec):
    first, _, last = spec.partition(":")
    return list(pd.date_range(month(first), month(last or first), freq="MS"))


def simulate_shift(batch):
    """A coding change in the source data: more visits recorded as chronic, and telehealth visits tripling."""
    batch = batch.copy()
    batch["chronic_share"] = (batch["chronic_share"] + 0.25).clip(upper=1)
    batch["telehealth_share"] = (batch["telehealth_share"] * 3).clip(upper=1)
    return batch


def validate(batch):
    """Step 1 checks: the batch is one full month of the contract, with no identifiers and no impossible values."""
    text_cols = batch.select_dtypes(include="object").columns
    identifier_like = batch[text_cols].astype(str).apply(
        lambda s: s.str.contains(r"\d{3}-\d{2}-\d{4}|@|\(\d{3}\)", regex=True)).to_numpy().sum()
    return [
        (f"{len(batch)} rows, one per product and payer group", len(batch) == batch[contract.SERIES_KEYS]
         .drop_duplicates().shape[0] and len(batch) > 0),
        ("payer groups are the four known values", set(batch.payer_group) <= set(contract.PAYER_GROUPS)),
        ("no negative visit counts", bool((batch[["visits", contract.TARGET_FORECAST]] >= 0).all().all())),
        ("no values that look like patient identifiers", identifier_like == 0),
    ]


def drift_check(reference, current, label):
    """Step 2: Evidently compares the case-mix features of the batch with the previous 12 months."""
    ref = models.build_matrix(reference)[MONITORED].reset_index(drop=True)
    cur = models.build_matrix(current)[MONITORED].reset_index(drop=True)
    definition = DataDefinition(numerical_columns=MONITORED)
    snapshot = Report([DataDriftPreset(method="ks", threshold=DRIFT_P_VALUE)]).run(
        reference_data=Dataset.from_pandas(ref, data_definition=definition),
        current_data=Dataset.from_pandas(cur, data_definition=definition))
    p_values = {}
    for m in snapshot.dict()["metrics"]:
        for col in MONITORED:
            if m["metric_name"].startswith("ValueDrift") and f"column={col}" in m["metric_name"]:
                p_values[col] = float(m["value"])
    os.makedirs(REPORTS, exist_ok=True)
    path = os.path.join(REPORTS, f"drift_{label}.html")
    snapshot.save_html(path)
    drifted = [c for c, p in p_values.items() if p < DRIFT_P_VALUE]
    return p_values, drifted, path


def alias_version(client, name, alias):
    try:
        return client.get_model_version_by_alias(name, alias)
    except Exception:
        return None


def fingerprint(*arrays):
    """A short hash of the predictions: identical inputs and seeds must give identical fingerprints."""
    h = hashlib.sha256()
    for a in arrays:
        h.update(np.round(np.asarray(a, dtype=float), 6).tobytes())
    return h.hexdigest()[:12]


def write_alert(entry):
    os.makedirs(os.path.dirname(ALERTS), exist_ok=True)
    with open(ALERTS, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")


def run(batch_month, shift=False, dry_run=False, df=None, quiet=False):
    """Run the six steps for one batch month. Returns a summary dictionary (used by the tests)."""
    started = time.time()
    label = f"{batch_month:%Y-%m}" + ("-shifted" if shift else "")
    client = MlflowClient()
    mlflow.set_experiment(models.EXPERIMENT)
    say = (lambda *a, **k: None) if quiet else print
    if df is None:
        df = models.load_features()

    # ---------- Step 1: ingest and validate ----------
    batch = df[df.target_month == batch_month].copy()
    if batch.empty:
        raise SystemExit(f"No rows for target month {batch_month:%Y-%m}: choose a month from 2021-03 to 2026-01.")
    if shift:
        batch = simulate_shift(batch)
    history = df[df.target_month < batch_month]
    reference = history[history.target_month >= batch_month - pd.DateOffset(months=12)]
    checks = validate(batch)
    if not quiet:
        banner(1, f"Ingest the {batch_month:%B %Y} batch" + (" (with a simulated shift)" if shift else ""))
        for text, ok in checks:
            print(f"  {text:<58} {'PASS' if ok else 'FAIL'}")
    if not all(ok for _, ok in checks):
        raise SystemExit("The batch failed validation: nothing was trained or promoted.")

    # ---------- Step 2: drift check ----------
    p_values, drifted, report = drift_check(models.labeled(reference), models.labeled(batch), label)
    if not quiet:
        banner(2, "Check the case mix for drift (Evidently, K-S test, previous 12 months as reference)")
        for col, p in p_values.items():
            print(f"  {col:<20} p-value {p:6.3f}   {'DRIFT' if p < DRIFT_P_VALUE else 'ok'}")
        print(f"  Report: {report}")

    # ---------- Step 3: score the batch with the champions ----------
    initialized = []
    champions = {}
    for name in (models.FORECASTER, models.CLASSIFIER):
        v = alias_version(client, name, CHAMPION)
        if v is None:
            base = alias_version(client, name, models.ALIAS)
            if base is None:
                raise SystemExit(f"{name} has no @baseline version: run labs/lab08/train_models.py first.")
            if not dry_run:
                client.set_registered_model_alias(name, CHAMPION, base.version)
            v = base
            initialized.append(name)
        champions[name] = v
    champ_f = mlflow.pyfunc.load_model(f"models:/{models.FORECASTER}/{champions[models.FORECASTER].version}")
    champ_c = mlflow.pyfunc.load_model(f"models:/{models.CLASSIFIER}/{champions[models.CLASSIFIER].version}")
    y = batch[contract.TARGET_FORECAST]
    labeled = models.labeled(batch)
    champ_forecast = models.score(champ_f, batch)
    champ_prob = models.score(champ_c, labeled)
    champ_wape = models.forecast_metrics(y, champ_forecast)["wape"]
    champ_auc = models.class_metrics(labeled[contract.TARGET_GROWTH], champ_prob)["auc_roc"]
    naive_wape = models.forecast_metrics(y, models.naive(batch))["wape"]

    # ---------- Step 4: train and score the challengers ----------
    forecaster = models.DemandForecaster(**FORECASTER_PARAMS).fit(history)
    classifier = models.GrowthClassifier(**CLASSIFIER_PARAMS).fit(models.labeled(history))
    new_forecast = forecaster.forecast(batch)
    new_prob = classifier.probability(labeled)
    new_wape = models.forecast_metrics(y, new_forecast)["wape"]
    new_auc = models.class_metrics(labeled[contract.TARGET_GROWTH], new_prob)["auc_roc"]
    fp = fingerprint(new_forecast, new_prob)
    if not quiet:
        banner(3, "Score the batch with the current champions and train challengers on every earlier month")
        print(f"  {'':<34}{'champion':>10}{'challenger':>12}")
        print(f"  {'Demand forecaster: WAPE':<34}{champ_wape:>10.1%}{new_wape:>12.1%}   "
              f"(naive {naive_wape:.1%})   v{champions[models.FORECASTER].version} is champion")
        print(f"  {'High-growth classifier: AUC-ROC':<34}{champ_auc:>10.3f}{new_auc:>12.3f}   "
              f"v{champions[models.CLASSIFIER].version} is champion")
        print(f"  Challengers trained on target months {history.target_month.min():%Y-%m} to "
              f"{history.target_month.max():%Y-%m} ({len(history):,} rows); fingerprint {fp}")

    # ---------- Step 5: decide ----------
    gate = "drift" if drifted else None
    promote_f = not drifted and new_wape < champ_wape
    promote_c = not drifted and new_auc > champ_auc

    def reason(promoted, better):
        if drifted:
            return "BLOCKED: drift in " + ", ".join(drifted)
        return "PROMOTE: challenger is better" if promoted else ("KEEP: challenger is not better" if not better
                                                                 else "KEEP")

    decisions = {models.FORECASTER: reason(promote_f, new_wape < champ_wape),
                 models.CLASSIFIER: reason(promote_c, new_auc > champ_auc)}

    # ---------- Step 6: record ----------
    tags = {"pipeline": "lab09", "batch_month": f"{batch_month:%Y-%m}", "simulated_shift": str(shift),
            "train_target_months": f"{history.target_month.min():%Y-%m} to {history.target_month.max():%Y-%m}",
            "drift": ", ".join(drifted) or "none", "data": "aggregate IQVIA NMTA visit counts; no patient identifiers",
            "feature_path": contract.ML_FEATURES, "sprint": "3"}
    versions = {}
    # MLflow prints a line for every run and registered version: keep the screen readable
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()), mlflow.start_run(run_name=f"pipeline-{label}" + ("-dry-run" if dry_run else "")) as parent:
        mlflow.set_tags({**tags, "dry_run": str(dry_run)})
        mlflow.log_metrics({"champion_wape": champ_wape, "challenger_wape": new_wape, "naive_wape": naive_wape,
                            "champion_auc_roc": champ_auc, "challenger_auc_roc": new_auc,
                            "drifted_features": len(drifted),
                            **{f"drift_p_{c}": p for c, p in p_values.items()}})
        mlflow.log_artifact(report, "drift")
        for name, model, sample_df, metric, value, promote in (
                (models.FORECASTER, forecaster, batch, "wape", new_wape, promote_f),
                (models.CLASSIFIER, classifier, labeled, "auc_roc", new_auc, promote_c)):
            with mlflow.start_run(run_name=f"challenger-{name.split('-')[1].lower()}-{label}", nested=True):
                mlflow.set_tags(tags)
                mlflow.log_params(FORECASTER_PARAMS if model is forecaster else CLASSIFIER_PARAMS)
                mlflow.log_metric(metric, value)
                if dry_run:
                    continue
                sample = sample_df[models.INPUT_COLUMNS].head(5)
                info = mlflow.pyfunc.log_model(name="model", python_model=model, code_paths=CODE,
                                               input_example=sample,
                                               signature=infer_signature(sample, model.predict(None, sample)))
                v = mlflow.register_model(info.model_uri, name)
                for k, val in {**tags, "decision": decisions[name]}.items():
                    client.set_model_version_tag(name, v.version, k, val)
                client.set_registered_model_alias(name, CHALLENGER, v.version)
                if promote:
                    client.set_registered_model_alias(name, CHAMPION, v.version)
                versions[name] = v.version
    if drifted:
        write_alert({"timestamp": pd.Timestamp.now(tz="UTC").isoformat(timespec="seconds"),
                     "batch_month": f"{batch_month:%Y-%m}", "simulated_shift": shift, "drifted": drifted,
                     "p_values": p_values, "action": "promotion blocked", "report": report, "dry_run": dry_run})
    if not dry_run:
        contract.log_lineage("lab09", "pipeline", [contract.LOCAL_FEATURES],
                             [f"models:/{n}/{v}" for n, v in versions.items()], len(history) + len(batch),
                             len(batch), started, batch_month=f"{batch_month:%Y-%m}", drift=drifted,
                             decisions=decisions)
    now = {n: (alias_version(client, n, CHAMPION) or champions[n]).version for n in decisions}
    if not quiet:
        banner(4, "Decide and record")
        for name in decisions:
            new_v = f"v{versions[name]}" if name in versions else "not registered (dry run)"
            print(f"  {name.split('-')[1]:<18} challenger {new_v:<26} {decisions[name]}")
        if drifted:
            print(f"  ALERT written to {ALERTS}")
        for name in initialized:
            print(f"  (@champion for {name.split('-')[1]} started from @baseline v{champions[name].version})")
        print(f"  @champion is now: DemandForecaster v{now[models.FORECASTER]}, "
              f"GrowthClassifier v{now[models.CLASSIFIER]}"
              + ("   (dry run: nothing in the registry changed)" if dry_run else ""))
        print(f"  Pipeline run {parent.info.run_id[:8]} took {time.time() - started:.0f} s")
    return {"batch": f"{batch_month:%Y-%m}", "drifted": drifted, "fingerprint": fp, "decisions": decisions,
            "champion": now, "challenger_wape": new_wape, "champion_wape": champ_wape,
            "challenger_auc": new_auc, "champion_auc": champ_auc}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--batch", required=True, help="a target month YYYY-MM, or a range YYYY-MM:YYYY-MM")
    p.add_argument("--simulate-shift", action="store_true", help="change the batch to test the drift alert")
    p.add_argument("--dry-run", action="store_true", help="run every step but change nothing in the registry")
    args = p.parse_args()
    df = models.load_features()
    results = []
    for b in batch_months(args.batch):
        print("=" * 100)
        print(f"Lab 9 pipeline: batch {b:%Y-%m}")
        print("=" * 100)
        results.append(run(b, args.simulate_shift, args.dry_run, df))
    if len(results) > 1:
        print("\n" + "=" * 100)
        print("Lab 9 pipeline: summary of all batches")
        print(f"  {'batch':<9}{'drift':<14}{'forecaster':<40}{'classifier':<40}")
        for r in results:
            print(f"  {r['batch']:<9}{(', '.join(r['drifted']) or 'none'):<14}"
                  f"{r['decisions'][models.FORECASTER]:<40}{r['decisions'][models.CLASSIFIER]:<40}")
        print("=" * 100)


if __name__ == "__main__":
    main()
