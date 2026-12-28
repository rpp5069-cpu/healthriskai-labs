# Lab 10: Execute Sprint 2 (continued): serve the models and test them under load

In Lab 9 the pipeline chose a `@champion` version of each model. In this lab you put those models behind a **prediction
API** that a planning dashboard could call, and you test it the way a team would before go-live:

1. **Serve** the `@champion` models with **FastAPI** in a new `api` container, loaded straight from the MLflow Model
   Registry.
2. **Protect** the API: an API key on every call, strict input checks (no unknown fields, so no patient identifiers),
   and an audit log of every request that records no feature values.
3. **Test** that the API gives the same answers as the registered models, and refuses bad requests.
4. **Load test** it with **Locust**: 50 simulated dashboard users for one minute, against latency targets.
5. **Roll back** a model version and reload the API without stopping it.

**Time:** about 90 minutes.
**Before you start:** finish Lab 9. The API serves the `@champion` versions that Lab 9 chose (DemandForecaster v4 and
GrowthClassifier v5 if you followed every step; if you trained more times in Lab 8, your version numbers are higher by
the same amount, and the predictions are the same).

> **Aggregate data.** As in Labs 5 to 9, the API works on aggregate IQVIA visit counts for product and payer-group
> series. It accepts no patient identifiers and returns none. The IQVIA file is licensed for this course only: never
> commit, upload, or share it, or anything built from it.

---

## Part A. Watch the preparation videos (about 40 minutes)

1. **Model Deployment using FastAPI and MLflow Model Registry** (25 minutes):
   <https://www.youtube.com/watch?v=8laO3snNDpQ>. Loading a registered model into a FastAPI service and calling it.
   The video uses MLflow 2.0 and model *stages*; this course uses MLflow 3 and *aliases* (`@champion`), which replace
   stages. The idea is the same.
2. **Load Testing your Machine Learning Application with Locust: Full Tutorial** (The Neural Maze, 17 minutes):
   <https://www.youtube.com/watch?v=31lSQ2xyFCA>. Load testing a FastAPI model service running in Docker: writing the
   locustfile, running the test, and reading the response-time charts. It's the same setup as this lab.

Optional reading: FastAPI's guide to request bodies and Pydantic models
(<https://fastapi.tiangolo.com/tutorial/body/>) and Locust's quick start
(<https://docs.locust.io/en/stable/quickstart.html>).

> These are third-party videos and may use different versions than this course. When they differ, follow these lab
> instructions.

---

## Part B. Get the latest files and start the API

**B1. Update your copy of the repository** the same way as in Lab 3, Part B, then check the files:

```powershell
cd $HOME\Documents\healthriskai\healthriskai-labs      # macOS / Linux: cd ~/Documents/healthriskai/healthriskai-labs
ls labs\lab10 -Name                              # macOS / Linux: ls labs/lab10
```

You should see `app.py`, `load_report.py`, `locustfile.py`, `README.md`, and `test_service.py`.

> **Run every command in this lab from this folder** (the one with `compose.yaml`).

**B2. Start MLflow and the API.** The `serve` profile adds the `api` container. Naming it in the command starts only
the API and the MLflow server it depends on, so Kafka and Spark stay stopped and don't compete with the load test for
CPU:

```powershell
$env:COMPOSE_PROFILES = "ml,serve"               # macOS / Linux: export COMPOSE_PROFILES=ml,serve
docker compose up -d --build api
docker compose ps
```

Wait until **mlflow** and **api** both say `(healthy)` (about a minute: the API loads the models from MLflow when it
starts). The API runs as 4 worker processes, so it can use several CPU cores; a reload reaches all of them. If you skipped Lab 9, the build takes about 2 minutes more, and the API serves the Lab 8 `@baseline` versions
instead.

**B3. Check that the API is up.** Open <http://localhost:8000/health> in your browser. You should see:

```json
{"status":"ok","models":{"DemandForecaster":{"version":4,"alias":"champion"},"GrowthClassifier":{"version":5,"alias":"champion"}},"loaded_at":"2026-12-10T22:42:04Z"}
```

`/health` is the only page that doesn't need the API key, so a monitoring tool can check it.

---

## Part C. Explore the API in its interactive docs

FastAPI writes the API's documentation for you from the code. Open <http://localhost:8000/docs>.

**C1. Read the endpoints.** You should see five: `GET /health`, `GET /model`, `POST /predict`, `POST /admin/reload`,
and `GET /stats`. Open **POST /predict** and look at the **Schema** under *Request body*: one entry per product and
payer group, with the same features as the Lab 7 feature contract. Each field has its rules (for example, `visits`
must be 0 or more, `payer_group` must be one of four values).

**C2. Enter the API key.** Click **Authorize** (top right), type `lab10-local-key`, click **Authorize**, then
**Close**.

> This is a local lab key: the API only listens on your own computer. A real deployment keeps the key in a secrets
> manager, never in the repository.

**C3. Ask for a forecast.** Open **POST /predict**, click **Try it out**, and replace the example with this request
for Eliquis, Medicare, January 2026:

```json
{"series": [{"product": "ELIQUIS", "payer_group": "MEDICARE", "visits": 3121, "visits_lag_1": 2948,
  "visits_lag_2": 3249, "visits_lag_12": 2690, "visits_avg_prev_3": 3161.33, "visits_avg_3": 3106.0,
  "yoy_change_pct": 16.0, "chronic_share": 1.0, "telehealth_share": 0.0269}]}
```

Click **Execute**. You should get status **200** and:

```json
{"request_id": "e9b728c25bfc",
 "models": {"DemandForecaster": {"version": 4, "alias": "champion"}, "GrowthClassifier": {"version": 5, "alias": "champion"}},
 "predictions": [{"product": "ELIQUIS", "payer_group": "MEDICARE", "forecast_visits": 3081.3,
                  "growth_probability": 0.0582, "high_growth": false, "small_cell": false}]}
```

The model forecasts about 3,081 visits for February 2026 (the actual count was 3,156) and gives a 6% chance of growth
above 10%. **Take a screenshot of the request and the response.**

**C4. Send a bad request.** Click **Try it out** again and add `"patient_id": "P001",` right after `{` in the series
entry. Click **Execute**. You should get status **422** and a message that names `patient_id` as an extra field that
isn't permitted. Then remove it and change `"MEDICARE"` to `"CASH"`: another **422**, naming the four allowed payer
groups. The API refuses anything outside the feature contract before a model ever sees it. **Take a screenshot of the
`patient_id` response.**

---

## Part D. Test the API

```powershell
docker compose exec mlflow python labs/lab10/test_service.py
```

The tests call the API from inside the Docker network, the way another service would. You should see:

```text
================ Lab 10: prediction API tests ================
  API is up and serves the @champion versions ({'DemandForecaster': 4, 'GrowthClassifier': 5}) PASS
  Request without the API key is refused (401)                       PASS
  Rejects a request with a negative visit count (422)                PASS
  Rejects a request with a payer group of CASH (422)                 PASS
  Rejects a request with a patient_id field (422)                    PASS
  Predictions for 6 fixed rows match the registered models           PASS
  A small cell gets a forecast but no growth probability             PASS
  Reload keeps the API answering and serves @champion ({'DemandForecaster': 4, 'GrowthClassifier': 5}) PASS
  Audit log records each request (8 lines; statuses [200, 401, 422]) PASS
  Every audit log line is readable (0 unreadable)                    PASS
  Audit log holds no feature values or identifiers                   PASS
----------------------------------------------------------------
  Example: ANAGRELIDE HCL (COMMERCIAL), forecast 32 visits, growth probability 0.40
  Since start: 8 requests, p95 latency 160.9 ms
Result: ALL CHECKS PASS
================================================================
```

(The number of audit lines, the number of requests, and the latency depend on what you did in Part C. The rest should
match.)

**Take a screenshot of this summary.** One check is worth a sentence in your review: a *small cell* (fewer than 11
visits a month on average) gets a forecast but no growth probability, the same small-cell rule as Lab 7.

---

## Part E. Load test with Locust

The file `labs\lab10\locustfile.py` describes a planning dashboard user: most of the time it asks for one series, now
and then for 20 series at once, and once in a while it sends a request with a mistake (and expects a 422). Each user
waits 0.5 to 1.5 seconds between requests.

**E1. Run 50 users for one minute:**

```powershell
docker compose exec mlflow locust -f labs/lab10/locustfile.py --headless --users 50 --spawn-rate 10 --run-time 60s --host http://api:8000 --csv data/serving/load --only-summary
```

After one minute, Locust prints its tables. The important columns are `# fails` (should be 0) and the percentiles
(50% and 95%).

**E2. Check the results against the targets:**

```powershell
docker compose exec mlflow python labs/lab10/load_report.py
```

You should see something like:

```text
=================== Lab 10: load test summary (Locust) ===================
  request                              count  failed   p50 ms   p95 ms   max ms
  /predict (1 row)                     2,274       0       17       54      187
  /predict (20 rows)                     414       0       23       64      187
  /predict (invalid, expect 422)         131       0        3       30       78
  All requests                         2,819       0       17       55      187
  Throughput: 47.8 requests per second
----------------------------------------------------------------------------
Check  p50 latency under 50 ms (17 ms)                              PASS
Check  p95 latency under 150 ms (55 ms)                             PASS
Check  no failed requests (0.00%)                                   PASS
============================================================================
```

Your counts and times will differ: they depend on your computer. The counts can also be a little lower than in
Locust's own table, because Locust saves its results file a moment before it stops. All three checks should pass. If
the p95 check fails, close other programs and run E1 again; if it still fails, write down your numbers and explain
them in your review.

**Take a screenshot of the load test summary.**

---

## Part F. Roll back a model and reload without downtime

Suppose the business team reports that the newest forecaster looks off, and asks for the previous version back while
they investigate. With aliases, a rollback is one change in the registry and one call to the API.

**F1. Note the current champion and find the previous one.** Version numbers depend on how many times you trained
in Labs 8 and 9, so work from what your registry shows:

1. In the API docs (<http://localhost:8000/docs>), run **GET /model** and write down the DemandForecaster version under
   `serving`. This is the **current champion** (version 4 if you followed every step exactly).
2. In MLflow (<http://localhost:5050>, **Model training** view), choose **Model registry** >
   **HealthRiskAI-DemandForecaster**, and find the **previous champion**: the version whose tags show
   `batch_month` **2025-09** and `decision` **PROMOTE: challenger is better** (version 3 if you followed every step).
   It has no alias now, because the October run replaced it.

**F2. Move the alias back.** Open the previous champion's version page, find **Aliases**, click the edit (pencil) icon,
add `champion`, and save. MLflow moves the alias off the current champion. Run **GET /model** again: the API still
serves the current champion, while the registry's champion is now the previous one. For example, if you followed every
step:

```json
{"serving": {"DemandForecaster": {"version": 4, "alias": "champion"}, ...},
 "registry_champion": {"DemandForecaster": 3, "GrowthClassifier": 5}, ...}
```

**F3. Reload.** Run **POST /admin/reload**. The response shows `before` (the current champion) and `after` (the
previous one). The API loads the new version first and then swaps it in, so it keeps answering requests the whole
time, and all 4 worker processes switch. Run the Eliquis request from C3 again: the forecast is now 3113.9, from the
previous champion.

**Take a screenshot of the reload response.**

**F4. Put it back.** In MLflow, add the `champion` alias back to the version you wrote down in F1, then run
**POST /admin/reload** once more. The API serves that version again, and the Eliquis forecast returns to 3081.3.

---

## Part G. Read the audit log

Every request, refused ones included, is one line in `data\serving\requests.jsonl`:

```powershell
Get-Content data\serving\requests.jsonl -Tail 3   # macOS / Linux: tail -n 3 data/serving/requests.jsonl
```

Each line records the time, a request ID (the API also returns it in the `X-Request-ID` header), the endpoint, the
status, the number of rows, the model versions, and the latency. It records **no feature values**: an auditor can see
who was served by which model version, and when, without the log becoming a second copy of the data. Then look at the
running totals: run **GET /stats** in the API docs.

**Take a screenshot of the last lines of the audit log.**

---

## Part H. Stop the infrastructure

```powershell
docker compose down
```

Your MLflow runs, registered models, and aliases are kept. The audit log and the load test results stay in
`data\serving` (they are not committed to Git).

---

## What to submit

A **PowerPoint presentation or a 10 to 15 minute video** that demonstrates your deployment, including:

1. A forecast from the API docs (Part C3) and the refused `patient_id` request (Part C4).
2. The API tests, all passing (Part D).
3. The load test summary, with one sentence on whether the API meets the targets and what limits it (Part E).
4. The rollback and reload (Part F), with one sentence on why aliases make rollback safe.
5. The audit log (Part G), with one sentence on what it records and what it leaves out, and why.
6. One page of sprint review and retrospective: what you would add before real go-live (for example, a secrets
   manager for the key, HTTPS, more than one API instance behind a load balancer, alerts on the p95 latency).

---

## Command summary

| Command | What it does |
|---|---|
| `docker compose up -d --build api` (with `COMPOSE_PROFILES=ml,serve`) | Start MLflow and the prediction API |
| <http://localhost:8000/docs> | Interactive API docs (key: `lab10-local-key`) |
| `docker compose exec mlflow python labs/lab10/test_service.py` | API tests |
| `docker compose exec mlflow locust -f labs/lab10/locustfile.py --headless --users 50 --spawn-rate 10 --run-time 60s --host http://api:8000 --csv data/serving/load --only-summary` | Load test |
| `docker compose exec mlflow python labs/lab10/load_report.py` | Check the load test against the targets |
| `docker compose logs api` | The API's own log, if something goes wrong |

Sprint 2 continues in Lab 11.
