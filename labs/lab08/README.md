# Lab 8: Execute Sprint 1 (continued): train, track, register, and audit the baseline models

In this lab you carry out the feature and model plan you wrote in Lab 7. Using the feature contract from Lab 7, you train two
baseline XGBoost models, track every run in MLflow, register the models in the MLflow Model Registry, check that they
are equally accurate across payer groups with Evidently, and test the whole chain from the feature store to the
registry:

| Track | Model | Target | Acceptance criterion |
|---|---|---|---|
| A | Demand forecaster (`XGBRegressor`) | Next month's visits for each product and payer group | Lower WAPE than the naive forecast that repeats this month's visits |
| B | High-growth classifier (`XGBClassifier`) | Next month more than 10% above the 3-month average | AUC-ROC of 0.70 or more |

Both are measured on the six test months (August 2025 to January 2026), which the models never see in training.
**WAPE** (weighted absolute percentage error) is the total forecast error as a share of the actual visits: 8% means
the forecasts miss by 8 visits for every 100 that happen.

**Time:** about 2 hours, including about 10 minutes to rebuild the data and, if you skipped Option 2 in Lab 7, a
one-time download of about 1 GB.
**Before you start:** finish Lab 7 and have your feature and model plan at hand. The IQVIA file from Canvas should be in your
`data\iqvia` folder.

> **Aggregate data.** As in Labs 5 to 7, this lab uses aggregate IQVIA visit counts with no patient identifiers. The
> IQVIA file is licensed for this course only: never commit, upload, or share it, or anything built from it.

---

## Part A. Watch the preparation videos (about 65 minutes)

1. **Time Series Forecasting with XGBoost - Use python and machine learning to predict energy consumption** (Rob
   Mulla, 23 minutes) <https://www.youtube.com/watch?v=vV12dGe_Fho>
2. **MLFlow Tutorial | ML Ops Tutorial** (codebasics) <https://www.youtube.com/watch?v=6ngxBkx05Fs>. Watch up to
   39:40: it covers experiment tracking (from 8:57) and the MLflow Model Registry (from 25:33). The last part sets up
   a hosted server on DagsHub, which this course doesn't use.

> These are third-party videos and may use different versions than this course. When they differ, follow these lab
> instructions.

---

## Part B. Get the latest files, start the infrastructure, and rebuild the data

**B1. Update your copy of the repository** the same way as in Lab 3, Part B, then check the files:

```powershell
cd $HOME\Documents\healthriskai\healthriskai-labs      # macOS / Linux: cd ~/Documents/healthriskai/healthriskai-labs
ls labs\lab08 -Name                              # macOS / Linux: ls labs/lab08
```

You should see `fairness_report.py`, `integration_test.py`, `models.py`, `README.md`, `storage_query.py`, and
`train_models.py`.

> **Run every command in this lab from this folder** (the one with `compose.yaml`).

**B2. Turn on the profiles for this window, then start the infrastructure.** This lab adds the `ml` profile: an
MLflow 3.16.1 tracking server in a container that also holds XGBoost 3.4.1 and Evidently 0.7.23. If you didn't build
it in Lab 7, the first start builds it, which takes about 5 to 10 minutes.

Option 1:

```powershell
$env:COMPOSE_PROFILES = "hdfs,ml"                # macOS / Linux: export COMPOSE_PROFILES=hdfs,ml
docker compose up -d --build
docker compose ps
```

Option 2: use `"hdfs,ml,mongodb"` on the first line instead.

Wait until **kafka**, **spark-master**, **namenode**, **datanode**, and **mlflow** (and for Option 2, **mongodb**)
say `(healthy)`. If you open a new PowerShell window during this lab, set `COMPOSE_PROFILES` there too.

**B3. Rebuild the data lake and the feature store** (about 6 minutes). `docker compose down` removed the data in
HDFS, so repeat Lab 7, Parts B3 and D2:

```powershell
docker compose exec namenode hdfs dfsadmin -safemode wait
docker compose exec namenode hdfs dfs -mkdir -p /datalake/raw/iqvia /datalake/staging /datalake/curated /datalake/dead-letter /datalake/profiles
docker compose exec namenode bash -c "hdfs dfs -put -f /opt/healthriskai/data/iqvia/*.csv /datalake/raw/iqvia/"
docker compose exec spark-master bash bin/submit.sh labs/lab06/day1_clean.py
docker compose exec spark-master bash bin/submit.sh labs/lab06/day2_enrich.py
docker compose exec spark-master bash bin/submit.sh labs/lab07/build_features.py
```

The last job should end with the same five PASS checks as in Lab 7. **Option 2 only:** also reload MongoDB:

```powershell
docker compose exec mlflow python labs/lab07/load_mongo.py
```

**B4. Open MLflow** at <http://localhost:5050>. At the top of the left sidebar, switch from **GenAI** to **Model
training**: this course trains classic machine-learning models, and the GenAI view shows only traces for AI apps. For
now there are no runs and no registered models (only an empty experiment called Default).

---

## Part C. Read how the models work

Open `labs\lab08\models.py` in a text editor and read `build_matrix()` and the two model classes. Three ideas matter:

- **Each series is scaled by its own recent level.** ELIQUIS for MEDICARE has about 3,000 visits a month; many
  series have fewer than 10. Instead of predicting raw counts, the forecaster predicts next month as a multiple of the
  3-month average (`visits_avg_3`), and then multiplies back. That lets one model learn from large and small series
  alike. (A plain XGBoost model on raw counts does *worse* than the naive forecast on this data.)
- **The naive forecast is the bar to beat.** "Next month = this month" is free and surprisingly good. A model that
  can't beat it isn't worth running.
- **The classifier skips small cells.** Rows under 11 visits a month have no growth label (Lab 7), and growth of 10%
  on 3 visits means nothing.

---

## Part D. Train, track, and register the models

**D1. Train the baseline models:**

Option 1:

```powershell
docker compose exec mlflow python labs/lab08/train_models.py
```

Option 2 reads the features from the MongoDB views, as the read-only `model_trainer` user:

```powershell
docker compose exec mlflow python labs/lab08/train_models.py --source mongo
```

This takes under a minute. MLflow prints a link for each run (`http://localhost:5000/...`); those point inside the
container, so use <http://localhost:5050> in your browser instead. At the end you should see:

```text
================== Lab 8: Sprint 1 evaluation summary ==================
Features: file   train 9,646 rows   test 1,092 rows (2025-08 to 2026-01)
Track A  Demand forecaster (next month's visits)        WAPE     MAE    RMSE
  XGBoost forecaster                                    8.4%    12.8    42.0
  Naive: repeat this month                             10.1%    15.4    56.2
  3-month average                                       8.6%    13.1    42.6
  Bias (mean error) +3.4 visits   R2 0.995
Track B  High-growth classifier (354 test rows, 22% high growth)
  AUC-ROC 0.746   precision 0.38   recall 0.67   F1 0.49
--------------------------------------------------------------------------
Check 1  forecaster beats the naive forecast (8.4% < 10.1%): PASS
Check 2  classifier AUC-ROC >= 0.70 (0.746): PASS
Registered HealthRiskAI-DemandForecaster version 1 (@baseline is version 1)
Registered HealthRiskAI-GrowthClassifier version 1 (@baseline is version 1)
==========================================================================
```

Your numbers may differ slightly in the last digit. **Take a screenshot of this summary.**

Read it the way you will present it. The forecaster beats the naive forecast clearly, but only just beats the 3-month
average (8.4% against 8.6%): a stronger target for Sprint 2. The classifier passes the AUC bar, and catches two of
every three real high-growth series (recall 0.67), at the cost of many false alarms (precision 0.38).

**D2. Try one change and compare the runs.** Run the training again with one setting changed, and give the run a
name, for example deeper trees:

```powershell
docker compose exec mlflow python labs/lab08/train_models.py --max-depth 5 --run-name deeper-trees
```

You can also try `--n-estimators` or `--learning-rate`. Each run registers a new version of each model, but the
`baseline` alias moves to it only if it passes the acceptance criterion **and** beats the version that has the alias
now. With `--max-depth 5`, both models get slightly worse (WAPE 8.9%, AUC 0.729), so the alias stays on version 1.

In MLflow (<http://localhost:5050>, in the **Model training** view), open **Experiments** > **HealthRiskAI-Sprint2**,
then **Runs** in the left sidebar. (If the experiment opens on an empty **Overview** page with traces, you are in the
GenAI view: switch to **Model training**.) Tick the two forecaster runs (`forecaster-baseline` and
`forecaster-deeper-trees`) and choose **Compare** to see their parameters and metrics side by side; turn on **Show diff
only** to see just what changed. Then open `forecaster-baseline` and its **Artifacts** tab: the chart
`forecast_vs_actual.png`, the test forecasts, and the feature contract.

**D3. Look at the Model Registry.** In MLflow, choose **Model registry** in the left sidebar (not the experiment's
**Models** page, which lists every model logged, without aliases). You should see **HealthRiskAI-DemandForecaster** and
**HealthRiskAI-GrowthClassifier**, each with its latest version and **baseline: Version 1** under **Aliased versions**.
Open a model and then a version: its tags record the feature path and the training and test months. **Take a
screenshot of the Registered Models page** showing both models and their aliases.

---

## Part E. Check fairness across payer groups

**E1. Run the fairness check:**

```powershell
docker compose exec mlflow python labs/lab08/fairness_report.py       # Option 2: add --source mongo
```

It loads both models from the registry by their `baseline` alias, scores the test months, and uses Evidently to
compute the metrics for each payer group. You should see:

```text
============== Lab 8: fairness check by payer group (test months) ==============
Demand forecaster                     rows      visits    WAPE  naive    bias  flag
  ALL                              1,092     166,726    8.4%  10.1%    +3.4
  COMMERCIAL                         342      95,828    7.8%  10.1%    +8.3
  MEDICAID                           288      13,594   13.1%  14.6%    +0.9
  MEDICARE                           312      54,290    7.2%   8.0%    +2.2
  UNKNOWN                            150       3,014   25.4%  27.0%    -0.8  GAP
  by series size
  large (1,000+ a month)              53     117,383    5.2%   7.4%   +51.4
  small (under 1,000)              1,039      49,343   16.0%  16.5%    +0.9  GAP
High-growth classifier                rows  high growth  AUC-ROC  recall  precision  flag
  ALL                                354           79    0.746    0.67       0.38
  COMMERCIAL                         126           21    0.752    0.71       0.38
  MEDICAID                            76           13    0.724    0.62       0.24
  MEDICARE                           111           25    0.732    0.60       0.38
  UNKNOWN                             41           20    0.740    0.75       0.56
----------------------------------------------------------------------------------
Flags: WAPE more than 5 points above overall; recall more than 10 points below overall. Flagged groups: 2
Evidently reports and tables saved in data/reports and logged to MLflow (run fairness-audit)
==================================================================================
```

**Take a screenshot of this summary.** Then look for the story in it, as you will in the demo:

- The forecaster beats the naive forecast for **every** payer group, but it is much less accurate for MEDICAID (13%)
  than for MEDICARE (7%). Medicaid covers lower-income patients, so under-forecasting their demand would mean fewer
  resources where they are needed most. It is just under the 5-point flag, so it deserves a sentence anyway.
- UNKNOWN (the payer wasn't recorded) is flagged. It is small (3,014 visits) and noisy: a data-quality limitation of
  the source more than a model problem.
- Small series are much harder to forecast than large ones. Most of the overall error comes from them.

**E2. Open the Evidently reports.** In File Explorer, open `data\reports\forecaster_report.html` and
`classifier_report.html` in your browser. They show the error distribution, predicted against actual, and (for the
classifier) the ROC curve and confusion matrix. Ignore the forecaster report's MAPE (about 75%): it divides by each
row's actual visits, and most small series have 0 or a handful of visits, so a miss of 2 visits counts as 100% or more.
That is why this course uses WAPE, which divides the total error by the total visits.

---

## Part F. Test the storage and ML layers together

**F1. Test 1: query the feature store in HDFS with Spark:**

```powershell
docker compose exec spark-master bash bin/submit.sh labs/lab08/storage_query.py
```

It reads only the `split=test` folder, selects the chronic-condition series (at least half of their visits are for
chronic conditions), and checks the column types and row counts against the contract. All three checks should say
PASS.

**F2. Tests 2 and 3: score from the registry, and trace the lineage:**

```powershell
docker compose exec mlflow python labs/lab08/integration_test.py      # Option 2: add --source mongo
```

You should see:

```text
================ Lab 8 Tests 2 and 3: registry and lineage ================
  Forecaster v1: one forecast per test row (1,092 = 1,092)             PASS
  Forecasts are numbers of 0 or more (no blanks, none negative)        PASS
  Every series has a forecast for all 6 test months (182 series)       PASS
  Classifier v1: probabilities between 0 and 1 (354 rows)              PASS
  Lineage log has lab06 day1_clean                                     PASS
  Lineage log has lab06 day2_enrich                                    PASS
  Lineage log has lab07 build_features                                 PASS
  Lineage log has lab08 train_models                                   PASS
  DemandForecaster v1 records its run, feature path, and time windows  PASS
  GrowthClassifier v1 records its run, feature path, and time windows  PASS
----------------------------------------------------------------------------
  Feature path: hdfs://namenode:8020/datalake/curated/ml_features
  Train months: 2021-03 to 2025-07   test months: 2025-08 to 2026-01
Result: ALL CHECKS PASS
============================================================================
```

**Take a screenshot of this summary.** Test 2 loads the models the way the serving app will in Sprint 2: by name and
alias, not by a file path.

---

## Part G. Prepare the mid-term demo and the retrospective

Using your screenshots, outline your team's 15 to 20 minute mid-term demo, following the agenda in Module 8: problem
context, architecture and governance, model performance in healthcare terms, fairness and ethics, and the
retrospective. For each metric you present, say what it means for planning care, not just the number. Then write a
one-page sprint review and retrospective, including **one ethical design decision** your team made (for example,
leaving the state breakdown out of the features so location can't stand in for race or income) and its trade-off.

---

## Part H. Stop the infrastructure

```powershell
docker compose down
```

The data in HDFS (and MongoDB) is removed. Your MLflow runs and registered models are kept in a Docker volume, so
they are still there the next time you start the `ml` profile; Sprint 2 serves the models from the registry. (To
delete them as well, run `docker compose down -v`, which also deletes Spark's download cache.)

---

## What to submit

Submit one **sprint review document** (Word or PDF) with:

1. **A screenshot of the evaluation summary** (Part D1), with both checks passing.
2. **A screenshot of the MLflow Registered Models page** (Part D3), showing both models with the `@baseline` alias, and one
   sentence on what your change in Part D2 did.
3. **A screenshot of the fairness summary** (Part E1), with two or three sentences on what it shows.
4. **A screenshot of the registry and lineage tests** (Part F2), with every check passing.
5. **Your mid-term demo outline and a one-page sprint review and retrospective** (Part G), including one ethical
   design decision and its trade-off.

---

## Command summary

| Command | What it does |
|---|---|
| `docker compose exec mlflow python labs/lab08/train_models.py` | Train, track, and register both models |
| `docker compose exec mlflow python labs/lab08/train_models.py --max-depth 5 --run-name NAME` | Train again with one setting changed |
| `docker compose exec mlflow python labs/lab08/fairness_report.py` | Fairness check by payer group with Evidently |
| `docker compose exec spark-master bash bin/submit.sh labs/lab08/storage_query.py` | Test 1: query the HDFS feature store |
| `docker compose exec mlflow python labs/lab08/integration_test.py` | Tests 2 and 3: registry scoring and lineage |
| Add `--source mongo` to the `mlflow` commands | Option 2: read the features from the MongoDB views |

Next: Lab 9.
