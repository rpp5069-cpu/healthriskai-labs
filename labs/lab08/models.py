"""Shared code for the Lab 8 model scripts: reading the feature table, the two baseline models, and the metrics.

The training, fairness, and integration scripts all import this file. Nothing here needs editing for the lab, but
read build_matrix(): it is where the features from the Lab 7 contract become the model's inputs.
"""
import os
import sys

import mlflow
import numpy as np
import pandas as pd
import xgboost as xgb

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lab07"))
import contract  # noqa: E402

EXPERIMENT = "HealthRiskAI-Sprint2"
FORECASTER = "HealthRiskAI-DemandForecaster"
CLASSIFIER = "HealthRiskAI-GrowthClassifier"
ALIAS = "baseline"
AUC_TARGET = 0.70
INPUT_COLUMNS = ["payer_group"] + contract.FEATURES   # what a caller passes to a registered model


def score(model, df):
    """Predict with a registered model, giving it each column in the type its signature asks for.

    Models logged before Lab 8 read every feature as a decimal number expect whole numbers for the visit counts, and
    MLflow refuses a decimal column for them. Matching the signature lets every model version be scored the same way.
    """
    schema = model.metadata.get_input_schema()
    x = df[INPUT_COLUMNS].copy()
    for spec in (schema.inputs if schema is not None else []):
        if spec.name not in x:
            continue
        kind = getattr(spec.type, "name", str(spec.type))
        if kind in ("long", "integer") and not x[spec.name].isna().any():
            x[spec.name] = x[spec.name].round().astype("int64")
        elif kind in ("double", "float"):
            x[spec.name] = x[spec.name].astype("float64")
    return np.asarray(model.predict(x))


# ---------- Reading the feature table ----------
def load_features(source="file"):
    """The Lab 7 feature table: from the local copy (Option 1) or the MongoDB views as model_trainer (Option 2)."""
    if source == "mongo":
        from pymongo import MongoClient
        host = os.environ.get("MONGO_HOST", "mongodb:27017")
        db = MongoClient(f"mongodb://model_trainer:trainer-lab@{host}/?authSource=healthriskai")["healthriskai"]
        df = pd.concat([pd.DataFrame(list(db[v].find({}, {"_id": 0})))
                        for v in ("v_training_features", "v_test_features")], ignore_index=True)
    else:
        if not os.path.exists(contract.LOCAL_FEATURES):
            raise SystemExit(f"{contract.LOCAL_FEATURES} not found: run labs/lab07/build_features.py first.")
        df = pd.read_csv(contract.LOCAL_FEATURES)
    for c in ("service_month", "target_month"):
        df[c] = pd.to_datetime(df[c])
    df["small_cell_flag"] = df["small_cell_flag"].astype(str).str.lower() == "true"
    df[contract.FEATURES] = df[contract.FEATURES].astype(float)  # one numeric type, whether read from CSV or MongoDB
    return df.sort_values(["product", "payer_group", "service_month"]).reset_index(drop=True)


def split(df):
    return df[df["split"] == "train"].copy(), df[df["split"] == "test"].copy()


# ---------- Features -> model inputs ----------
def build_matrix(df):
    """Scale each series by its own recent level, so one model fits large and small products alike.

    The model sees this month and earlier months as ratios to the 3-month average (visits_avg_3), the shares, the
    year-over-year change, the size of the series (log of the average), and the payer group.
    """
    level = df["visits_avg_3"].replace(0, np.nan)
    x = pd.DataFrame({
        "this_month": df["visits"] / level,
        "last_month": df["visits_lag_1"] / level,
        "two_months_ago": df["visits_lag_2"] / level,
        "same_month_last_year": df["visits_lag_12"] / level,
        "previous_3_months": df["visits_avg_prev_3"] / level,
        "yoy_change": df["yoy_change_pct"] / 100.0,
        "chronic_share": df["chronic_share"],
        "telehealth_share": df["telehealth_share"],
        "series_size": np.log1p(df["visits_avg_3"]),
    })
    for g in contract.PAYER_GROUPS:
        x[f"payer_{g.lower()}"] = (df["payer_group"] == g).astype(int)
    return x.astype(float)


# ---------- The two baseline models, packaged for the MLflow Model Registry ----------
class DemandForecaster(mlflow.pyfunc.PythonModel):
    """Predicts next month's visits. Inside, XGBoost predicts next month as a multiple of the 3-month average."""

    def __init__(self, **params):
        self.params = params
        self.model = None

    def fit(self, df):
        level = df["visits_avg_3"]
        keep = level > 0                    # a series with no recent visits is forecast as 0
        self.model = xgb.XGBRegressor(**self.params)
        self.model.fit(build_matrix(df[keep]), df.loc[keep, contract.TARGET_FORECAST] / level[keep],
                       sample_weight=level[keep])   # weight by size, as WAPE does
        return self

    def forecast(self, df):
        ratio = self.model.predict(build_matrix(df))
        return np.where(df["visits_avg_3"] > 0, np.clip(ratio, 0, None) * df["visits_avg_3"], 0.0)

    def predict(self, context, model_input: pd.DataFrame, params=None):
        return pd.Series(self.forecast(model_input), name="forecast_visits")


class GrowthClassifier(mlflow.pyfunc.PythonModel):
    """Predicts the probability that next month's visits are more than 10% above the 3-month average."""

    def __init__(self, **params):
        self.params = params
        self.model = None

    def fit(self, df):
        y = df[contract.TARGET_GROWTH]
        params = {"scale_pos_weight": (1 - y.mean()) / y.mean(), **self.params}  # balance the rarer class
        self.model = xgb.XGBClassifier(**params)
        self.model.fit(build_matrix(df), y)
        return self

    def probability(self, df):
        return self.model.predict_proba(build_matrix(df))[:, 1]

    def predict(self, context, model_input: pd.DataFrame, params=None):
        return pd.Series(self.probability(model_input), name="growth_probability")


def labeled(df):
    """Rows the classifier uses: not small cells (small cells have no growth label)."""
    return df[~df["small_cell_flag"]].copy()


# ---------- Baselines and metrics ----------
def naive(df):
    """The naive forecast: next month = this month."""
    return df["visits"].to_numpy(dtype=float)


def three_month_average(df):
    return df["visits_avg_3"].to_numpy(dtype=float)


def forecast_metrics(actual, predicted):
    actual = np.asarray(actual, dtype=float)
    err = np.asarray(predicted, dtype=float) - actual
    total = actual.sum()
    return {"wape": float(np.abs(err).sum() / total) if total else float("nan"),
            "mae": float(np.abs(err).mean()),
            "rmse": float(np.sqrt((err ** 2).mean())),
            "r2": float(1 - (err ** 2).sum() / ((actual - actual.mean()) ** 2).sum()),
            "bias": float(err.mean())}


def class_metrics(actual, probability, threshold=0.5):
    from sklearn.metrics import f1_score, precision_score, recall_score, roc_auc_score
    flagged = (np.asarray(probability) >= threshold).astype(int)
    return {"auc_roc": float(roc_auc_score(actual, probability)),
            "precision": float(precision_score(actual, flagged, zero_division=0)),
            "recall": float(recall_score(actual, flagged, zero_division=0)),
            "f1": float(f1_score(actual, flagged, zero_division=0)),
            "positive_rate": float(np.mean(actual))}
