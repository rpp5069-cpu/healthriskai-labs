"""Lab 7, Part C: inspect the curated IQVIA tables that Sprint 1 (Lab 6) produced.

Run from the repository folder after rebuilding the curated zone:
    docker compose exec spark-master bash bin/submit.sh labs/lab07/inspect_curated.py

Prints the schema, row count, visit total, and month range of each curated table, and the visits by payer group: the
facts your feature and model plan and feature contract build on.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import contract

spark = SparkSession.builder.appName("lab07-inspect-curated").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

visits = spark.read.parquet(contract.VISITS)
products = spark.read.parquet(contract.PRODUCT_FEATURES)

print("\n=== curated/nmta_visits: schema ===")
visits.printSchema()
print("=== curated/monthly_product_features: schema ===")
products.printSchema()

print("=== Visits by payer group (curated/nmta_visits) ===")
(visits.groupBy("payer_group")
       .agg(F.count("*").alias("rows"), F.sum("total_visits").alias("visits"),
            F.countDistinct("product").alias("products"))
       .orderBy("payer_group").show(truncate=False))


def summary(df, visit_col):
    r = df.agg(F.count("*").alias("rows"), F.sum(visit_col).alias("visits"),
               F.countDistinct("service_month").alias("months"),
               F.min("service_month").alias("first"), F.max("service_month").alias("last")).first()
    return r


v = summary(visits, "total_visits")
p = summary(products, "visits")
series = visits.select("product", "payer_group").distinct().count()
n_products = products.select("product").distinct().count()
ok = v["visits"] == p["visits"]

print("================= Lab 7: curated tables from Sprint 1 =================")
print(f"  nmta_visits                  {v['rows']:>9,} rows   {v['visits']:>11,} visits   "
      f"{v['months']} months ({v['first']} to {v['last']})")
print(f"  monthly_product_features     {p['rows']:>9,} rows   {p['visits']:>11,} visits   "
      f"{n_products} products x {p['months']} months")
print(f"  Product and payer-group series in nmta_visits     {series:>5}")
print("------------------------------------------------------------------------")
print(f"Check  both tables hold the same visits ({v['visits']:,} = {p['visits']:,}): {'PASS' if ok else 'FAIL'}")
print("========================================================================\n")
spark.stop()
if not ok:
    raise SystemExit(1)
