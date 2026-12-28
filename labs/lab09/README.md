# Lab 9: Execute Sprint 2: an automated retraining pipeline with drift detection

In this lab you turn the one-off training from Lab 8 into an **MLOps pipeline** that runs every time a new month of
IQVIA data arrives. For each new month (a *batch*), the pipeline checks the data, looks for drift, compares the current
models with freshly retrained ones, and promotes a new model only when it is better and the data looks normal:

1. **Ingest and validate** the batch: one row per product and payer group, known payer groups, no negative counts,
   nothing that looks like a patient identifier.
2. **Check for drift** with Evidently: does the case mix (chronic share, telehealth share, series size) look like the
   previous 12 months?
3. **Score the batch** with the current **champion** models (the `@champion` alias in the MLflow Model Registry).
4. **Train challengers** on every earlier month, and score the same batch with them.
5. **Decide**: promote a challenger to `@champion` only if it beats the champion on the batch **and** no drift was
   found. Otherwise keep the champion, and if there was drift, raise an alert.
6. **Record** everything: MLflow runs, registry versions with their decision, a drift report, alerts, and the lineage
   log.

**Time:** about 90 minutes.
**Before you start:** finish Lab 8. Your MLflow runs and registered models from Lab 8 are still in MLflow (they are
kept after `docker compose down`), and the Lab 7 feature table is still in `data\ml`.

> **Aggregate data.** As in Labs 5 to 8, this lab uses aggregate IQVIA visit counts with no patient identifiers. The
> IQVIA file is licensed for this course only: never commit, upload, or share it, or anything built from it.

---

## Part A. Watch the preparation videos (about 25 minutes)

1. **Detect Data Drift in Python: Know When to Retrain Your Model** (Professor Py: AI Foundations, 8 minutes):
   <https://www.youtube.com/watch?v=m1Mr0oY3yQI>. What drift is, how a statistical test compares a new batch with a
   reference batch, and why drift is a signal to look before you retrain.
2. **When to retrain machine learning models** (Evidently AI, 17 minutes):
   <https://www.youtube.com/watch?v=oqyyVp-t5A8>. Retraining on a schedule versus retraining when a trigger such as
   drift fires, the tradeoffs of each, and how to decide whether a new model should replace the current one. This is
   the decision the Lab 9 pipeline makes every month. The video is from the makers of Evidently, the drift tool this lab
   uses. For model versions and aliases, look back at the MLflow Model Registry part of the Lab 8 codebasics video.

Optional reading: the MLflow Model Registry guide (<https://mlflow.org/docs/latest/ml/model-registry>), especially the
section on aliases such as `@champion`, and the Evidently Data Drift preset
(<https://docs.evidentlyai.com/metrics/preset_data_drift>).

> These are third-party videos and may use different versions than this course. When they differ, follow these lab
> instructions.

---

## Part B. Get the latest files and start MLflow

**B1. Update your copy of the repository** the same way as in Lab 3, Part B, then check the files:

```powershell
cd $HOME\Documents\healthriskai\healthriskai-labs      # macOS / Linux: cd ~/Documents/healthriskai/healthriskai-labs
ls labs\lab09 -Name                              # macOS / Linux: ls labs/lab09
```

You should see `pipeline.py`, `README.md`, and `test_pipeline.py`.

> **Run every command in this lab from this folder** (the one with `compose.yaml`).

**B2. Start MLflow.** This lab needs only the `ml` profile, and only the MLflow container: naming it in the command
leaves Kafka and Spark stopped, which saves memory and CPU. The image gains new packages for Lab 10, so the first
start rebuilds it (about 2 minutes):

```powershell
$env:COMPOSE_PROFILES = "ml"                     # macOS / Linux: export COMPOSE_PROFILES=ml
docker compose up -d --build mlflow
docker compose ps
```

Wait until **mlflow** says `(healthy)`. It should be the only container listed.

**B3. Check what Lab 9 starts from.** Open MLflow at <http://localhost:5050> (in the **Model training** view) and
choose **Model registry**. You should see **HealthRiskAI-DemandForecaster** and **HealthRiskAI-GrowthClassifier** with
`baseline: Version 1`, and two versions each (the Lab 8 run and the Part D2 run with one setting changed). Then
check the feature table:

```powershell
ls data\ml -Name                                 # macOS / Linux: ls data/ml
```

You should see `feature_contract.json` and `ml_features.csv`.

> **If either is missing** (for example, you ran `docker compose down -v`, or you are on a new computer): rebuild the
> feature table with Lab 8, Part B3 (start the `hdfs,ml` profiles), then run the two training commands from Lab 8,
> Parts D1 and D2. That gives you the same starting point.

> **About version numbers.** The outputs in this lab assume each model has two versions before you start. If you
> trained more times in Lab 8, every version number you see is higher by the same amount. The scores and the
> decisions are the same.

---

## Part C. Read the pipeline

Open `labs\lab09\pipeline.py` in a text editor and find the six steps in the `run()` function. Notice three design
choices:

- **Champion and challenger.** The registry keeps two aliases for each model. `@champion` is the version the API will
  serve in Lab 10; `@challenger` is the newest candidate. The first run starts `@champion` from your Lab 8
  `@baseline`.
- **A fair comparison.** The champion and the challenger are scored on the same new month, which neither was trained
  on. The challenger is trained on every month before it, so it has one more month of history than the last one.
- **What drift means here.** Visit ratios (this month compared with last month or last year) move with the seasons
  every month, so the pipeline doesn't monitor them. It monitors the **case mix**: the share of chronic visits, the
  share of telehealth visits, and the size of the series. Those stay stable unless something changes in the data,
  such as a coding change at the source. Evidently runs a Kolmogorov-Smirnov test on each; a p-value under 0.05 means
  drift.

---

## Part D. Run the pipeline on new months of data

The test months from Lab 8 (August 2025 to January 2026) now play the part of new data arriving one month at a time.
August 2025 is the first month after the Lab 8 training window, so start with September.

**D1. Run the pipeline for September 2025:**

```powershell
docker compose exec mlflow python labs/lab09/pipeline.py --batch 2025-09
```

It takes about 15 seconds. You should see:

```text
====================================================================================================
Lab 9 pipeline: batch 2025-09
====================================================================================================

[Step 1] Ingest the September 2025 batch
  182 rows, one per product and payer group                  PASS
  payer groups are the four known values                     PASS
  no negative visit counts                                   PASS
  no values that look like patient identifiers               PASS

[Step 2] Check the case mix for drift (Evidently, K-S test, previous 12 months as reference)
  chronic_share        p-value  1.000   ok
  telehealth_share     p-value  0.923   ok
  series_size          p-value  0.558   ok
  Report: data/reports/drift_2025-09.html

[Step 3] Score the batch with the current champions and train challengers on every earlier month
                                      champion  challenger
  Demand forecaster: WAPE                 7.9%        7.6%   (naive 6.2%)   v1 is champion
  High-growth classifier: AUC-ROC        0.767       0.738   v1 is champion
  Challengers trained on target months 2021-03 to 2025-08 (9,828 rows); fingerprint 8727842e36f4

[Step 4] Decide and record
  DemandForecaster   challenger v3                         PROMOTE: challenger is better
  GrowthClassifier   challenger v3                         KEEP: challenger is not better
  (@champion for DemandForecaster started from @baseline v1)
  (@champion for GrowthClassifier started from @baseline v1)
  @champion is now: DemandForecaster v3, GrowthClassifier v1
  Pipeline run 2d95e02d took 7 s
```

(The run ID and the time are different on every computer. The scores, versions, and decisions should match.)

**Take a screenshot of this output.** Two things are worth a sentence in your sprint review. The pipeline promoted
the new forecaster but kept the old classifier: each model is judged on its own. And in this month, both forecasters
did worse than simply repeating last month (naive 6.2%): one month is a small, noisy sample, which is why the decision
only compares champion and challenger, and why you will watch several months.

**D2. Run the next four months in order:**

```powershell
docker compose exec mlflow python labs/lab09/pipeline.py --batch 2025-10:2026-01
```

It prints the same four steps for each month (about a minute in all), then a summary:

```text
Lab 9 pipeline: summary of all batches
  batch    drift         forecaster                              classifier
  2025-10  none          PROMOTE: challenger is better           PROMOTE: challenger is better
  2025-11  none          KEEP: challenger is not better          PROMOTE: challenger is better
  2025-12  none          KEEP: challenger is not better          KEEP: challenger is not better
  2026-01  none          KEEP: challenger is not better          KEEP: challenger is not better
```

**Take a screenshot of the summary.** At the end, `@champion` is DemandForecaster v4 and GrowthClassifier v5. Most
months keep the champion: a pipeline that retrains every month doesn't have to replace the model every month.

---

## Part E. Simulate drift and confirm the alert

Now pretend that the source changed how it records visits in January 2026: many more visits coded as chronic, and
telehealth visits tripling. The pipeline should catch it and refuse to promote anything.

**E1. Run January 2026 again with the simulated shift:**

```powershell
docker compose exec mlflow python labs/lab09/pipeline.py --batch 2026-01 --simulate-shift
```

You should see drift in Step 2 and a blocked promotion in Step 4:

```text
[Step 2] Check the case mix for drift (Evidently, K-S test, previous 12 months as reference)
  chronic_share        p-value  0.000   DRIFT
  telehealth_share     p-value  0.002   DRIFT
  series_size          p-value  0.899   ok
  Report: data/reports/drift_2026-01-shifted.html
...
[Step 4] Decide and record
  DemandForecaster   challenger v8                         BLOCKED: drift in chronic_share, telehealth_share
  GrowthClassifier   challenger v8                         BLOCKED: drift in chronic_share, telehealth_share
  ALERT written to data/alerts/alerts.jsonl
  @champion is now: DemandForecaster v4, GrowthClassifier v5
```

**Take a screenshot of Steps 2 and 4.** The challengers were still trained and registered (so the team can study
them), but `@champion` didn't move. Look at Step 3 too: with the shifted data, the champion forecaster's WAPE rises
from 8.2% to 9.1%. Drift doesn't always break a model, but it is the moment to check before trusting a new one.

**E2. Look at the evidence.** In File Explorer, open `data\reports\drift_2026-01-shifted.html` in your browser and
compare the chronic and telehealth distributions with `data\reports\drift_2026-01.html` (the same month without the
shift). Then look at the alert:

```powershell
Get-Content data\alerts\alerts.jsonl             # macOS / Linux: cat data/alerts/alerts.jsonl
```

In a real deployment, this alert would page the team; here it is a line in a log that the team reviews before
promoting anything.

---

## Part F. Look at the pipeline in MLflow

In MLflow (<http://localhost:5050>, **Model training** view):

1. **Experiments** > **HealthRiskAI-Sprint2** > **Runs**: each `pipeline-…` run has two challenger runs nested under it
   (click the **+** beside it). Open `pipeline-2026-01-shifted` and look at its metrics (champion and challenger scores,
   drift p-values) and its **Artifacts** (the drift report).
2. **Model registry** > **HealthRiskAI-DemandForecaster**: the `champion` alias is on version 4 and `challenger` on
   version 8. Open version 8: its tags record the batch, the training months, the drift found, and the decision
   (`BLOCKED: drift in chronic_share, telehealth_share`).

**Take a screenshot of the Model registry page for HealthRiskAI-DemandForecaster**, showing the versions and the two
aliases.

---

## Part G. Test the pipeline's reliability

```powershell
docker compose exec mlflow python labs/lab09/test_pipeline.py
```

The tests run the pipeline three more times in dry-run mode (nothing in the registry changes). You should see:

```text
================== Lab 9: pipeline reliability tests ==================
  Reproducible: same batch, same fingerprint (d792c6dd7498 = d792c6dd7498) PASS
  No false alarm: 2026-01 without the shift has no drift                   PASS
  Drift alert: the shifted batch is flagged (chronic_share, telehealth_share) PASS
  Promotion is blocked for both models when drift is found                 PASS
  Dry runs leave @champion unchanged                                       PASS
  Both models have a @champion and a @challenger version                   PASS
  Each challenger version records its batch and decision                   PASS
  Lineage log has 6 pipeline run(s)                                        PASS
  Alert log has a drift alert with the blocked promotion                   PASS
------------------------------------------------------------------------
  @champion: DemandForecaster v4, GrowthClassifier v5
Result: ALL CHECKS PASS
========================================================================
```

**Take a screenshot of this summary.**

---

## Part H. Stop the infrastructure

```powershell
docker compose down
```

Your MLflow runs, registered models, and aliases are kept. Lab 10 serves the `@champion` versions.

---

## What to submit

A **PowerPoint presentation or a 10 to 15 minute video** that demonstrates your pipeline, including:

1. The first pipeline run (Part D1) and the summary of the next four months (Part D2), with one sentence on why most
   months kept the champion.
2. The simulated drift (Part E1) and the drift report, with one sentence on what changed and why promotion was
   blocked.
3. The MLflow Model Registry page with the `champion` and `challenger` aliases (Part F).
4. The pipeline reliability tests, all passing (Part G).
5. One page of sprint review and retrospective: what worked, what you would change in the promotion rule, and one
   compliance control the pipeline enforces.

---

## Command summary

| Command | What it does |
|---|---|
| `docker compose exec mlflow python labs/lab09/pipeline.py --batch 2025-09` | Run the pipeline for one new month |
| `docker compose exec mlflow python labs/lab09/pipeline.py --batch 2025-10:2026-01` | Run it for several months in order |
| `docker compose exec mlflow python labs/lab09/pipeline.py --batch 2026-01 --simulate-shift` | Test the drift alert |
| `docker compose exec mlflow python labs/lab09/pipeline.py --batch 2026-01 --dry-run` | Run every step without changing the registry |
| `docker compose exec mlflow python labs/lab09/test_pipeline.py` | Reliability tests |

Next: Lab 10.
