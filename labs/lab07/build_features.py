"""Lab 7, Part D: build the governed Sprint 2 feature table (Option 1: the HDFS Parquet feature store).

Run from the repository folder:
    docker compose exec spark-master bash bin/submit.sh labs/lab07/build_features.py

Reads curated/nmta_visits from Lab 6 and builds one row per product, payer group, and month with:
  - the features a model may use (this month, earlier months, shares), built only from this month and earlier ones
  - two targets for Lab 8: next month's visits (forecasting) and whether next month grows by more than 10%
    (classification)
  - a small-cell flag for series averaging fewer than 11 visits a month
  - a temporal split: train on target months up to July 2025, test on August 2025 to January 2026

Writes the table to HDFS (curated/ml_features, one folder per split) and a copy to data/ml on your computer for the
model scripts in Lab 8, then checks the feature contract.
"""
import csv
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "lab06"))
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import contract
import nmta

started = time.time()
spark = SparkSession.builder.appName("lab07-build-features").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

visits = spark.read.parquet(contract.VISITS)
rows_in = visits.count()
visits_in = visits.agg(F.sum("total_visits")).first()[0]
product_visits = spark.read.parquet(contract.PRODUCT_FEATURES).agg(F.sum("visits")).first()[0]

# ---------- One monthly series per product and payer group ----------
monthly = (visits.groupBy("product", "payer_group", "service_month")
           .agg(F.sum("total_visits").alias("visits"),
                F.sum(F.when(F.col("is_chronic"), F.col("total_visits")).otherwise(0)).alias("chronic_visits"),
                F.sum("setting_telehealth").alias("telehealth_visits")))
# Every series gets every month, with 0 where it had no visits, so "last month" always means last month.
grid = (visits.select("product", "payer_group").distinct()
        .crossJoin(visits.select("service_month").distinct()))
series = grid.join(monthly, ["product", "payer_group", "service_month"], "left").fillna(0)
n_series = series.select("product", "payer_group").distinct().count()
n_months = series.select("service_month").distinct().count()
grid_visits = series.agg(F.sum("visits")).first()[0]

w = Window.partitionBy(*contract.SERIES_KEYS).orderBy("service_month")
features = (series
            .withColumn("visits_lag_1", F.lag("visits", 1).over(w))
            .withColumn("visits_lag_2", F.lag("visits", 2).over(w))
            .withColumn("visits_lag_12", F.lag("visits", 12).over(w))
            .withColumn("visits_avg_prev_3", F.round(F.avg("visits").over(w.rowsBetween(-3, -1)), 2))
            .withColumn("visits_avg_3", F.round(F.avg("visits").over(w.rowsBetween(-2, 0)), 2))
            .withColumn("yoy_change_pct", F.round(F.try_divide((F.col("visits") - F.col("visits_lag_12")) * 100.0,
                                                               F.col("visits_lag_12")), 1))
            .withColumn("chronic_share", F.round(F.try_divide("chronic_visits", "visits"), 4))
            .withColumn("telehealth_share", F.round(F.try_divide("telehealth_visits", "visits"), 4))
            # the targets look one month ahead; they are never used as features
            .withColumn(contract.TARGET_FORECAST, F.lead("visits", 1).over(w))
            .withColumn("target_month", F.add_months("service_month", 1)))
# Keep months that have a full year of history and a next month to predict.
features = features.filter(F.col("visits_lag_12").isNotNull() & F.col(contract.TARGET_FORECAST).isNotNull())
small = F.col("visits_avg_3") < contract.SMALL_COUNT
features = (features
            .withColumn("small_cell_flag", small)
            .withColumn(contract.TARGET_GROWTH,
                        F.when(small, F.lit(None).cast("int"))
                         .otherwise((F.col(contract.TARGET_FORECAST) >
                                     F.col("visits_avg_3") * contract.GROWTH_THRESHOLD).cast("int")))
            .withColumn("split", F.when(F.col("target_month") <= F.lit(contract.TRAIN_LAST_TARGET).cast("date"),
                                        "train").otherwise("test"))
            .select(*contract.COLUMNS))

# ---------- Option 1: write the governed feature store to HDFS ----------
features.repartition("split").write.mode("overwrite").partitionBy("split").parquet(contract.ML_FEATURES)
stored = spark.read.parquet(contract.ML_FEATURES)

# ---------- Contract checks ----------
counts = {r["split"]: r["n"] for r in stored.groupBy("split").agg(F.count("*").alias("n")).collect()}
bounds = {r["split"]: (r["first"], r["last"]) for r in
          stored.groupBy("split").agg(F.min("target_month").alias("first"), F.max("target_month").alias("last"))
                .collect()}
months_per_series = series.groupBy(*contract.SERIES_KEYS).count().agg(F.min("count"), F.max("count")).first()
id_fields, id_values, _ = nmta.compliance_check(stored)
n_small = stored.filter("small_cell_flag").count()
small_labeled = stored.filter(F.col("small_cell_flag") & F.col(contract.TARGET_GROWTH).isNotNull()).count()
growth = stored.filter(~F.col("small_cell_flag")).groupBy("split").agg(F.avg(contract.TARGET_GROWTH).alias("rate"))
growth = {r["split"]: r["rate"] for r in growth.collect()}

ok1 = grid_visits == visits_in == product_visits
ok2 = months_per_series[0] == months_per_series[1] == n_months
ok3 = bounds["train"][1] < bounds["test"][0]
ok4 = not id_fields and id_values == 0
ok5 = small_labeled == 0

print("\n=== Example: ELIQUIS, MEDICARE, the last three test months ===")
(stored.filter((F.col("product") == "ELIQUIS") & (F.col("payer_group") == "MEDICARE"))
       .orderBy(F.desc("target_month")).limit(3).orderBy("target_month")
       .select("service_month", "target_month", "visits", "visits_lag_1", "visits_avg_3", "chronic_share",
               contract.TARGET_FORECAST, contract.TARGET_GROWTH, "split").show(truncate=False))

total = sum(counts.values())
print("================= Lab 7: Sprint 2 feature contract =================")
print(f"  Source: curated/nmta_visits                {rows_in:>9,} rows   ({visits_in:,} visits)")
print(f"  Series (product x payer group)             {n_series:>9}   x {n_months} months")
print(f"  Feature rows -> curated/ml_features        {total:>9,}")
print(f"    train  target months {bounds['train'][0]} to {bounds['train'][1]}   {counts['train']:>7,} rows")
print(f"    test   target months {bounds['test'][0]} to {bounds['test'][1]}   {counts['test']:>7,} rows")
print(f"  Small cells (under 11 visits a month)      {n_small:>9,}   flagged, no growth label")
print(f"  High-growth rate (other rows)   train {growth['train']:.1%}   test {growth['test']:.1%}")
print("----------------------------------------------------------------------")
print(f"Check 1  every visit is in the series ({grid_visits:,} = {visits_in:,}): {'PASS' if ok1 else 'FAIL'}")
print(f"Check 2  every series has all {n_months} months: {'PASS' if ok2 else 'FAIL'}")
print(f"Check 3  no leakage: last train target {bounds['train'][1]} < first test target {bounds['test'][0]}: "
      f"{'PASS' if ok3 else 'FAIL'}")
print(f"Check 4  no patient identifiers ({len(id_fields)} fields, {id_values} values): {'PASS' if ok4 else 'FAIL'}")
print(f"Check 5  small cells carry no growth label ({small_labeled} labeled): {'PASS' if ok5 else 'FAIL'}")
print("======================================================================\n")

# ---------- Local copy for Lab 8 (small: about 11,000 rows) ----------
os.makedirs(contract.LOCAL_DIR, exist_ok=True)
rows = stored.select(*contract.COLUMNS).orderBy("product", "payer_group", "service_month").collect()
with open(contract.LOCAL_FEATURES, "w", newline="", encoding="utf-8") as f:
    out = csv.writer(f)
    out.writerow(contract.COLUMNS)
    for r in rows:
        out.writerow(["" if r[c] is None else r[c] for c in contract.COLUMNS])
info = contract.describe()
info.update({"rows": {"train": counts["train"], "test": counts["test"]}, "series": n_series,
             "small_cells": n_small, "hdfs_path": contract.ML_FEATURES, "local_copy": contract.LOCAL_FEATURES})
with open(contract.LOCAL_CONTRACT, "w", encoding="utf-8") as f:
    json.dump(info, f, indent=2, default=str)
print(f"Wrote {len(rows):,} rows to {contract.LOCAL_FEATURES} and the contract to {contract.LOCAL_CONTRACT}\n")

contract.log_lineage("lab07", "build_features", [contract.VISITS], [contract.ML_FEATURES, contract.LOCAL_FEATURES],
                     rows_in, total, started, train_rows=counts["train"], test_rows=counts["test"])
spark.stop()
if not all([ok1, ok2, ok3, ok4, ok5]):
    raise SystemExit(1)
