"""Lab 8, Part F, Test 1: query the governed feature store in HDFS with Spark.

Run from the repository folder:
    docker compose exec spark-master bash bin/submit.sh labs/lab08/storage_query.py

Reads only the test folder of curated/ml_features (partition pruning), selects chronic-condition series (at least
half of the visits are for chronic conditions), and checks the schema and the row counts against the contract.
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lab07"))
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import contract

spark = SparkSession.builder.appName("lab08-storage-query").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

store = spark.read.parquet(contract.ML_FEATURES)
test = store.filter(F.col("split") == "test")
chronic = test.filter(F.col("chronic_share") >= 0.5)

print("\n=== Chronic-condition series in the test months, by payer group ===")
(chronic.groupBy("payer_group")
        .agg(F.countDistinct("product").alias("products"), F.count("*").alias("rows"),
             F.sum(contract.TARGET_FORECAST).alias("next_month_visits"))
        .orderBy("payer_group").show(truncate=False))

types = dict(store.dtypes)
expected = {"product": "string", "payer_group": "string", "service_month": "date", "target_month": "date",
            "visits": "bigint", "visits_avg_3": "double", "chronic_share": "double", "small_cell_flag": "boolean",
            contract.TARGET_FORECAST: "bigint", contract.TARGET_GROWTH: "int", "split": "string"}
wrong = {c: types.get(c) for c, t in expected.items() if types.get(c) != t}
with open(contract.LOCAL_CONTRACT, encoding="utf-8") as f:
    rows = json.load(f)["rows"]
n_test, n_chronic = test.count(), chronic.count()
months = test.select("target_month").distinct().count()

ok1 = not wrong
ok2 = n_test == rows["test"]
ok3 = months == 6
print("============== Lab 8 Test 1: storage query (HDFS feature store) ==============")
print(f"  Test rows in curated/ml_features                  {n_test:>7,}")
print(f"  Chronic-condition rows (chronic_share >= 0.5)     {n_chronic:>7,}")
print("--------------------------------------------------------------------------------")
print(f"Check 1  column types match the contract: {'PASS' if ok1 else 'FAIL ' + str(wrong)}")
print(f"Check 2  test rows match the Lab 7 contract ({n_test:,} = {rows['test']:,}): {'PASS' if ok2 else 'FAIL'}")
print(f"Check 3  the test split covers 6 target months ({months}): {'PASS' if ok3 else 'FAIL'}")
print("================================================================================\n")
spark.stop()
if not (ok1 and ok2 and ok3):
    raise SystemExit(1)
