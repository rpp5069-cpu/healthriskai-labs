# Lab 7: Plan the rest of Sprint 1: governed feature storage and the feature contract

In this lab you put Module 7's planning into practice: the plan for the rest of Sprint 1. You inspect the curated IQVIA tables from Lab 6,
choose your team's storage option, and build the **feature contract** that Lab 8's two models will use: one row per
product, payer group, and month, with the features, two targets, a small-cell flag, and a temporal train/test split.

| Option | Governed feature storage | What it adds |
|---|---|---|
| **1 (default)** | HDFS Parquet feature store: `curated/ml_features`, one folder per split | Nothing new: Spark and HDFS from Labs 5 and 6 |
| **2** | Option 1, plus MongoDB 8.0: a collection with a `$jsonSchema` validator, indexes, views, and custom roles | A MongoDB container and the Python tools image |

**Time:** about 75 minutes for Option 1, about 105 minutes for Option 2 (including a one-time download of about
2 GB).
**Before you start:** finish Lab 6. The IQVIA file from Canvas should be in your `data\iqvia` folder.

> **Aggregate data.** As in Labs 5 and 6, this lab uses aggregate IQVIA visit counts with no patient identifiers.
> The IQVIA file is licensed for this course only: never commit, upload, or share it, or anything built from it.

---

## Part A. Watch the preparation videos (about 25 minutes)

1. **Applying Schema Validation in MongoDB Compass** (Colin Talks Tech)
   <https://www.youtube.com/watch?v=LG5rai5QB9g>
2. **MongoDB: User and Role Management for Database Security** (CodeLucky)
   <https://www.youtube.com/watch?v=9ZJKQLk53wg>

Both show governance ideas the feature contract uses: rules a record must meet before it is stored, and roles that
limit who can read what. Option 2 builds them in MongoDB.

> These are third-party videos and may use different versions than this course. When they differ, follow these lab
> instructions.

---

## Part B. Get the latest files, start the infrastructure, and rebuild the curated zone

**B1. Update your copy of the repository** the same way as in Lab 3, Part B (`git pull`, or download the ZIP
again; if you download it, copy the IQVIA file back into `data\iqvia`), then check the files:

```powershell
cd $HOME\Documents\healthriskai\healthriskai-labs      # macOS / Linux: cd ~/Documents/healthriskai/healthriskai-labs
ls labs\lab07 -Name                              # macOS / Linux: ls labs/lab07
```

You should see `build_features.py`, `contract.py`, `inspect_curated.py`, `load_mongo.py`, `README.md`, and
`sprint1_model_plan_template.md`.

> **Run every command in this lab from this folder** (the one with `compose.yaml`).

**B2. Turn on the profiles for this window, then start the infrastructure.**

Option 1:

```powershell
$env:COMPOSE_PROFILES = "hdfs"                   # macOS / Linux: export COMPOSE_PROFILES=hdfs
docker compose up -d
```

Option 2 adds MongoDB and the Python tools image (the `ml` profile). The first time, Docker builds the image, which
takes about 5 to 10 minutes:

```powershell
$env:COMPOSE_PROFILES = "hdfs,ml,mongodb"        # macOS / Linux: export COMPOSE_PROFILES=hdfs,ml,mongodb
docker compose up -d --build
```

Then check the status:

```powershell
docker compose ps
```

Wait until **kafka**, **spark-master**, **namenode**, and **datanode** say `(healthy)`, and for Option 2 also
**mlflow** and **mongodb**. If you open a new PowerShell window during this lab, set `COMPOSE_PROFILES` there too.

**B3. Load the raw file and rebuild the curated zone.** `docker compose down` at the end of Lab 6 removed the data
in HDFS, so repeat Lab 6, Part B3 and Days 1 and 2 (about 5 minutes in total):

```powershell
docker compose exec namenode hdfs dfsadmin -safemode wait
docker compose exec namenode hdfs dfs -mkdir -p /datalake/raw/iqvia /datalake/staging /datalake/curated /datalake/dead-letter /datalake/profiles
docker compose exec namenode bash -c "hdfs dfs -put -f /opt/healthriskai/data/iqvia/*.csv /datalake/raw/iqvia/"
docker compose exec spark-master bash bin/submit.sh labs/lab06/day1_clean.py
docker compose exec spark-master bash bin/submit.sh labs/lab06/day2_enrich.py
```

Both Lab 6 jobs should end with every check saying PASS, as in Lab 6.

---

## Part C. Inspect the curated tables

**C1. Run the inspection job:**

```powershell
docker compose exec spark-master bash bin/submit.sh labs/lab07/inspect_curated.py
```

It prints the schema of both curated tables, the visits by payer group, and then:

```text
================= Lab 7: curated tables from Sprint 1 =================
  nmta_visits                    632,690 rows     2,892,144 visits   72 months (2020-02-01 to 2026-01-01)
  monthly_product_features         4,320 rows     2,892,144 visits   60 products x 72 months
  Product and payer-group series in nmta_visits       182
------------------------------------------------------------------------
Check  both tables hold the same visits (2,892,144 = 2,892,144): PASS
========================================================================
```

Look at the payer-group table: COMMERCIAL and MEDICARE hold most of the visits, while MEDICAID and UNKNOWN are much
smaller. Keep that in mind: it is why Lab 8 checks the models' accuracy for each payer group.

---

## Part D. Build the feature contract (Option 1: the HDFS Parquet feature store)

Every team does this part; Option 2 builds on it.

**D1. Read the contract.** Open `labs\lab07\contract.py` in a text editor. It defines, in one place:

| Item | Definition |
|---|---|
| Grain | One row per product, payer group (COMMERCIAL, MEDICAID, MEDICARE, UNKNOWN), and month |
| Features | This month's visits, the visits 1, 2, and 12 months earlier, the averages of the previous 3 months and of the latest 3 months (`visits_avg_3`), the year-over-year change, and the chronic and telehealth shares |
| Target 1 (forecasting) | `target_next_visits`: next month's visits |
| Target 2 (classification) | `target_high_growth`: 1 if next month's visits are more than 10% above `visits_avg_3` |
| Small cells | `small_cell_flag`: the series averages fewer than 11 visits a month. Small cells are never published and get no growth label |
| Temporal split | **train**: target months up to July 2025; **test**: August 2025 to January 2026 (the last six months) |

Every feature is built from the current month and earlier months only. The targets look one month ahead and are never
used as features. Splitting by time, not at random, means the model is always tested on months it has never seen,
just as it would be used.

**D2. Run the feature job:**

```powershell
docker compose exec spark-master bash bin/submit.sh labs/lab07/build_features.py
```

This takes about a minute. It writes the feature table to HDFS (`curated/ml_features`, with one folder per split) and
a copy to `data\ml` on your computer for Lab 8. You should see three example rows for ELIQUIS (MEDICARE), then:

```text
================= Lab 7: Sprint 1 feature contract =================
  Source: curated/nmta_visits                  632,690 rows   (2,892,144 visits)
  Series (product x payer group)                   182   x 72 months
  Feature rows -> curated/ml_features           10,738
    train  target months 2021-03-01 to 2025-07-01     9,646 rows
    test   target months 2025-08-01 to 2026-01-01     1,092 rows
  Small cells (under 11 visits a month)          7,103   flagged, no growth label
  High-growth rate (other rows)   train 23.2%   test 22.3%
----------------------------------------------------------------------
Check 1  every visit is in the series (2,892,144 = 2,892,144): PASS
Check 2  every series has all 72 months: PASS
Check 3  no leakage: last train target 2025-07-01 < first test target 2025-08-01: PASS
Check 4  no patient identifiers (0 fields, 0 values): PASS
Check 5  small cells carry no growth label (0 labeled): PASS
======================================================================
```

**Take a screenshot of this summary:** it's part of your submission. Every check must say PASS.

Two numbers are worth a sentence in your plan. First, two-thirds of the rows are small cells: most product and payer
series are tiny, so the classifier learns from the 3,635 larger rows. Second, the test set is six months of 182
series, so one unusual month can move the results.

**D3. Look at the feature store.** On <http://localhost:9870>, choose **Utilities** > **Browse the file system** and
open `datalake/curated/ml_features`. You should see the folders `split=train` and `split=test`. A model that only
needs the test months reads only that folder.

---

## Part E. Option 2 only: the MongoDB 8.0 governed feature store

Skip this part if your team chose Option 1.

**E1. Load and govern the feature table in MongoDB:**

```powershell
docker compose exec mlflow python labs/lab07/load_mongo.py
```

The script runs in the Python tools container. It creates the `ml_features` collection with a `$jsonSchema`
validator (required fields, payer groups limited to the four known values, visit counts of 0 or more), a unique index
on product, payer group, and month, three views, and three roles:

| Role and user | Can read | Can write |
|---|---|---|
| `pipeline_writer` | `ml_features` | `ml_features` |
| `model_trainer` | `v_training_features`, `v_test_features` | nothing |
| `analyst` | `v_features_publishable` (no small cells) | nothing |

Then it tests the rules. You should see:

```text
============ Lab 7 Option 2: MongoDB 8.0 governed feature store ============
  Collection healthriskai.ml_features: 10,738 documents, $jsonSchema validator, 2 indexes
  Views: v_training_features, v_test_features, v_features_publishable
  Roles: pipeline_writer, model_trainer, analyst
------------------------------------------------------------------------------
  Loaded rows = feature table (10,738 = 10,738)                        PASS
  Loaded visits = feature table (2,349,199 = 2,349,199)                PASS
  Validator rejects negative visits                                    PASS
  Validator rejects an unknown payer group (CASH)                      PASS
  Validator rejects a record with no visits field                      PASS
  model_trainer reads v_training_features (9,646 = 9,646)              PASS
  model_trainer reads v_test_features (1,092 = 1,092)                  PASS
  model_trainer cannot read the base collection                        PASS
  analyst reads v_features_publishable (3,635 rows, 0 small cells)     PASS
  analyst cannot read the base collection or the test view             PASS
  analyst cannot write                                                 PASS
==============================================================================
```

**Take a screenshot of this summary** as well. Every line must say PASS.

> **Why 2,349,199 visits here, not 2,892,144?** The feature table starts in February 2021, because every row needs a
> full year of history (`visits_lag_12`), and ends with December 2025, the last month that has a next month to
> predict. All 2,892,144 visits are in the series (Check 1 in Part D2); the feature rows cover the months in between.

**E2. Optional: see the analyst role for yourself.** Run this one command, which signs in to MongoDB as `analyst`:

```powershell
docker compose exec mongodb mongosh "mongodb://analyst:analyst-lab@localhost:27017/healthriskai?authSource=healthriskai" --quiet --eval "print(db.v_features_publishable.countDocuments({})); db.ml_features.findOne()"
```

It prints `3635` (the analyst can read the publishable view), then `MongoServerError: not authorized on healthriskai
to execute command { find: "ml_features" ... }` (the analyst can't read the full collection). Both lines mean the
roles work. If you have MongoDB Compass installed, you can do the same there: paste
`mongodb://analyst:analyst-lab@localhost:27017/?authSource=healthriskai` into Compass's **New Connection** box (not
into PowerShell), open `v_features_publishable`, then try `ml_features`. (These are local lab passwords; the database
only listens on your own computer.)

---

## Part F. Write your feature and model plan

Copy `labs\lab07\sprint1_model_plan_template.md` into a Word or Google document and fill it in, using the numbers from your
feature contract summary. It asks for your sprint goal, your storage option and why you chose it, the feature contract,
three acceptance criteria, the seven Module 7 tasks with story points, and the risks. Lab 8 executes this plan.

---

## Part G. Stop the infrastructure

```powershell
docker compose down
```

The data in HDFS and MongoDB is removed with the containers. The feature table copy in `data\ml` and your lineage log
in `data\lineage` stay on your computer, and Lab 8 uses them.

---

## What to submit

1. **A screenshot of the feature contract summary** from **Part D2**, with every check passing. Option 2 teams also
   include the MongoDB governance summary from **Part E1**.
2. **Your feature and model plan** (one to two pages), with your storage option and three measurable acceptance criteria.

---

## Command summary

| Command | What it does |
|---|---|
| `docker compose exec spark-master bash bin/submit.sh labs/lab07/inspect_curated.py` | Inspect the curated tables |
| `docker compose exec spark-master bash bin/submit.sh labs/lab07/build_features.py` | Build and check the feature contract (Option 1) |
| `docker compose exec mlflow python labs/lab07/load_mongo.py` | Load and govern the features in MongoDB (Option 2) |
| `docker compose up -d --build` | Start the infrastructure, building the Python tools image if needed |

Next: Lab 8.
