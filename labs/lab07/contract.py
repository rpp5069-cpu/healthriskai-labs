"""The Sprint 2 feature contract: one place for the names, paths, and rules that Labs 7 and 8 share.

The Spark jobs (Lab 7) and the Python model scripts (Lab 8) both import this file, so the feature table, the temporal
split, and the targets are defined exactly once. Nothing here needs editing for the lab.
"""
import datetime
import json
import os
import time

LAKE = os.environ.get("HEALTHRISKAI_LAKE", "hdfs://namenode:8020/datalake")
CURATED = f"{LAKE}/curated"
VISITS = f"{CURATED}/nmta_visits"                       # from Lab 6, Day 2
PRODUCT_FEATURES = f"{CURATED}/monthly_product_features"  # from Lab 6, Day 2
ML_FEATURES = f"{CURATED}/ml_features"                  # Option 1: the governed feature store (this lab)

# A copy of the feature table on your computer, for the model scripts in Lab 8 (git ignores data/ml).
LOCAL_DIR = os.environ.get("HEALTHRISKAI_ML_DIR", "data/ml")
LOCAL_FEATURES = os.path.join(LOCAL_DIR, "ml_features.csv")
LOCAL_CONTRACT = os.path.join(LOCAL_DIR, "feature_contract.json")
LINEAGE_LOG = os.environ.get("HEALTHRISKAI_LINEAGE", "data/lineage/lineage.jsonl")

# One time series per product and payer group: 4 payer groups, so fairness can be checked by payer.
SERIES_KEYS = ["product", "payer_group"]
PAYER_GROUPS = ["COMMERCIAL", "MEDICAID", "MEDICARE", "UNKNOWN"]

# Each row describes one series in one month (service_month) and predicts the next month (target_month).
FEATURES = ["visits", "visits_lag_1", "visits_lag_2", "visits_lag_12", "visits_avg_prev_3", "visits_avg_3",
            "yoy_change_pct", "chronic_share", "telehealth_share"]
TARGET_FORECAST = "target_next_visits"      # next month's visits (regression)
TARGET_GROWTH = "target_high_growth"        # 1 if next month is more than 10% above the 3-month average
GROWTH_THRESHOLD = 1.10
SMALL_COUNT = 11                            # averages below 11 visits a month are small cells

# Temporal split by the month being predicted: train on targets up to July 2025, test on the last six months.
TRAIN_LAST_TARGET = "2025-07-01"
TEST_FIRST_TARGET = "2025-08-01"
TEST_LAST_TARGET = "2026-01-01"

COLUMNS = (["product", "payer_group", "service_month", "target_month"] + FEATURES +
           ["small_cell_flag", TARGET_FORECAST, TARGET_GROWTH, "split"])


def describe():
    """The contract as a dictionary, saved next to the local feature table."""
    return {
        "grain": "one row per product, payer group, and month",
        "series_keys": SERIES_KEYS,
        "payer_groups": PAYER_GROUPS,
        "features": FEATURES,
        "targets": {
            TARGET_FORECAST: "visits in the next month (target_month)",
            TARGET_GROWTH: f"1 if next month's visits are more than {round((GROWTH_THRESHOLD - 1) * 100)}% above "
                           "visits_avg_3 (this month and the two before); empty for small cells",
        },
        "small_cell_flag": f"visits_avg_3 below {SMALL_COUNT} visits a month; never published, no growth label",
        "split": {"train": f"target_month up to {TRAIN_LAST_TARGET}",
                  "test": f"target_month {TEST_FIRST_TARGET} to {TEST_LAST_TARGET}"},
        "identifiers": "none: aggregate visit counts only",
    }


def log_lineage(lab, step, inputs, outputs, records_in, records_out, started, **extra):
    """Append one audit entry to the lineage log, in the same format as Lab 6."""
    entry = {"timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
             "lab": lab, "step": step, "inputs": inputs, "outputs": outputs, "records_in": records_in,
             "records_out": records_out, "records_rejected": 0,
             "seconds": round(time.time() - started, 1), **extra}
    os.makedirs(os.path.dirname(LINEAGE_LOG), exist_ok=True)
    with open(LINEAGE_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
