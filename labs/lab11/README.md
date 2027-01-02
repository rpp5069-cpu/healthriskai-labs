# Lab 11: Execute Sprint 2 (continued): monitor the system, alert on failures and drift, and close the sprint

In Lab 10 you put the models behind a prediction API and tested it under load. A team doesn't stop there: once a
service is live, someone has to know within minutes when it breaks, slows down, or starts getting data it wasn't
trained on. In this lab you add that layer and then close Sprint 2:

1. **Collect** the logs: **Filebeat** ships the API's audit log (Lab 10) to **Elasticsearch**, with security on and a
   separate user for each service.
2. **See** them: a **Kibana** dashboard of p95 latency, failed requests, availability, and data drift.
3. **Watch** them: an **Apache Airflow** DAG runs the monitor every 5 minutes. It checks the API, reads the last 5
   minutes of the audit log, and checks the newest data batch for drift with **Evidently**.
4. **Alert**: the rules in `monitoring/alert_rules.yaml` (latency, errors, wrong API keys, API down, drift) send an
   email to **Mailpit** when a rule starts firing, and again when it clears.
5. **Test** it the way a team would before go-live: stop the API, send bad requests and wrong keys, inject drift, and
   measure how long each problem takes to reach the inbox. Then reconstruct the incidents from the logs.

**Time:** about 2 hours (most of Part F is waiting for the 5-minute monitoring rounds).
**Before you start:** finish Lab 10. This lab monitors the Lab 10 API and checks drift on the Lab 7 feature table
(`data\ml\ml_features.csv`).

> **Aggregate data.** As in Labs 5 to 10, everything here works on aggregate IQVIA visit counts for product and
> payer-group series. The logs record request times, statuses, and latencies, never feature values or patient
> identifiers. The IQVIA file is licensed for this course only: never commit, upload, or share it, or anything built
> from it.

---

## Part A. Watch the preparation videos

1. **Write your first DAG in Airflow 3 for beginners** (Data with Marc):
   <https://www.youtube.com/watch?v=dX6p-EwnkP4>. A DAG written with the `@dag` and `@task` decorators, the same style
   as this lab's monitoring DAG.
2. **Kibana Log Analysis Tutorial**: <https://www.youtube.com/watch?v=8io8qEfMvWQ>. Searching and filtering application
   logs in Kibana Discover, and turning them into charts.

Optional reading: Airflow's TaskFlow tutorial
(<https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html>) and Elastic's guide to ES|QL in Discover
(<https://www.elastic.co/docs/explore-analyze/discover/try-esql>).

> These are third-party videos and may use different versions than this course. When they differ, follow these lab
> instructions.

---

## Part B. Get the latest files and start the monitoring stack

**B1. Update your copy of the repository** the same way as in Lab 3, Part B, then check the files:

```powershell
cd $HOME\Documents\healthriskai\healthriskai-labs      # macOS / Linux: cd ~/Documents/healthriskai/healthriskai-labs
ls labs\lab11 -Name                              # macOS / Linux: ls labs/lab11
```

You should see `dags`, `inject_drift.py`, `monitor.py`, `README.md`, `test_monitoring.py`, and `traffic.py`. Two more
folders are new: `infra\elastic` (the Elasticsearch users and the Filebeat settings) and `monitoring` (the alert rules).

> **Run every command in this lab from this folder** (the one with `compose.yaml`).

**B2. Check that the Lab 7 feature table is there.** The drift check reads it:

```powershell
Test-Path data\ml\ml_features.csv                # macOS / Linux: ls data/ml/ml_features.csv
```

It should say `True`. If not, run Lab 7, Part C again (`build_features.py`).

**B3. Start the API and the monitoring stack.** The `monitor` profile adds seven containers: Elasticsearch, Kibana,
Filebeat, Airflow and its Postgres database, Mailpit, and two short setup containers that create the users and the
Kibana data view and then exit. Naming the services starts only them and what they depend on, so Kafka, Spark, and
HDFS stay stopped:

```powershell
$env:COMPOSE_PROFILES = "ml,serve,monitor"       # macOS / Linux: export COMPOSE_PROFILES=ml,serve,monitor
docker compose up -d --build api airflow filebeat kibana-setup mailpit
docker compose ps
```

The first start downloads about 3 GB of images and builds the Airflow image, so it takes 5 to 10 minutes. Wait until
**elasticsearch**, **kibana**, **airflow**, **mlflow**, and **api** all say `(healthy)`. Then check that both setup
containers finished:

```powershell
docker compose ps -a elastic-setup kibana-setup
```

Both should say `Exited (0)`. (`docker compose logs elastic-setup` shows each step it did.)

**B4. Open the four web pages.** All of them listen only on your own computer:

| Page | Address | Sign in as |
|---|---|---|
| Kibana (logs and dashboards) | <http://localhost:5601> | `analyst` / `analyst-lab` |
| Airflow (the monitoring DAG) | <http://localhost:8090> | `admin` / `healthriskai-lab` |
| Mailpit (the alert inbox) | <http://localhost:8025> | no sign-in |
| Prediction API (Lab 10) | <http://localhost:8000/docs> | key `lab10-local-key` |

> These are local lab passwords: every service listens only on your computer. Lesson 12 covers how a real deployment
> keeps passwords and keys in a secrets manager and puts the services behind HTTPS.

**B5. Send some traffic to the API**, so the monitor has something to measure. This sends about 4 requests a second
for 2 minutes:

```powershell
docker compose exec api python labs/lab11/traffic.py
```

You should see something like `Sent 427 /predict requests in 2 minutes. Status codes: 200: 427`.

---

## Part C. Test the monitoring stack

```powershell
docker compose exec airflow python labs/lab11/test_monitoring.py
```

The tests run inside the Airflow container, the way the monitor itself does. You should see:

```text
================ Lab 11: monitoring tests (2026-12-27 02:47 UTC) ================
  Elasticsearch refuses a request with no user (401) (got 401)          PASS
  Monitor user can read but not write; Filebeat user cannot read (monitor write 403, writer read 403) PASS
  API audit log is in Elasticsearch (8,221 requests; statuses [200, 401, 404, 422]) PASS
  @timestamp comes from each line's own time (newest 2026-12-27T02:46:22Z) PASS
  Dashboard query (ES|QL p95 per minute) runs (latest minute: 82 requests, p95 28 ms) PASS
  Kibana has the HealthRiskAI logs data view (signed in as analyst)     PASS
  Airflow has the monitoring DAG, unpaused, every 5 minutes (schedule */5 * * * *) PASS
  The DAG has run successfully (5 successful of the last 5 runs)        PASS
  Alert rules file is valid (7 rules, every 5 min)                      PASS
  Mailpit is reachable for alert emails (0 emails in the inbox)         PASS
  Newest real month stays under the drift limit (0.168 vs 0.25)         PASS
  Shifted copy (Lab 9 coding change) goes over the drift limit (0.605 vs 0.25) PASS
----------------------------------------------------------------------------------
Result: ALL CHECKS PASS
==================================================================================
```

(The request counts and statuses include your Lab 10 requests, so they depend on what you did there; the latency, the
times, and the number of runs depend on your computer. The drift numbers should match.)

**Take a screenshot of this summary.** Two checks are worth a sentence in your review:

- **Least privilege.** Filebeat signs in as `lab11_writer`, which can add log lines but can't read them. The monitor
  signs in as `lab11_monitor`, which can read but can't change anything. You sign in to Kibana as `analyst`, who can
  read only the `healthriskai-*` logs. If one password leaks, the damage stops at that one job.
- **The drift limit.** The monitor compares the newest month with the 12 months before it and scores each feature with
  the Wasserstein distance (Earth Mover's Distance), scaled so that 0 means "looks the same". The limit is **0.25**.
  On the real data, 0.25 raised no false alarm in any of the 47 months from February 2022 to December 2025; the highest
  real month scored 0.243 (telehealth share, April 2022). A limit of 0.1
  would have raised false alarms in 26 of those 47 months.

---

## Part D. Build the service health dashboard in Kibana

**D1. Sign in.** Open <http://localhost:5601> and sign in as `analyst` / `analyst-lab`.

**D2. Look at the raw logs.** Open the menu (top left) > **Discover**. Pick the data view **HealthRiskAI logs** and set
the time range (top right) to **Last 1 hour**. Each document is one line from one of four log files; the field
`log_type` says which:

| `log_type` | From | One line per |
|---|---|---|
| `api` | `data\serving\requests.jsonl` (Lab 10) | API request |
| `checks` | `data\monitoring\checks.jsonl` | monitoring round (every 5 minutes) |
| `alerts` | `data\monitoring\alerts.jsonl` | alert email (FIRING or RESOLVED) |
| `lab9` | `data\alerts\alerts.jsonl` (Lab 9) | drift alert from the retraining pipeline |

Type this in the search bar and press Enter: `log_type : "api"`. Only the API's requests are left. Click a document
to open it: you see the time, endpoint, status, latency, and model versions, and no feature values. (So far every
request has succeeded. After the alert tests in Part F you'll come back and filter on `status >= 400`.)

**D3. Chart p95 latency with ES|QL.** ES|QL is Elasticsearch's query language: one source, then steps joined by `|`.
In Discover, click **Query in ES|QL** (top right), replace the query with this, and click **Search**:

```sql
FROM healthriskai-api
| WHERE path == "/predict"
| STATS p95_ms = PERCENTILE(latency_ms, 95) BY minute = BUCKET(@timestamp, 1 minute)
| SORT minute
```

Kibana draws a chart above the results table. (A yellow note, "No limit defined, adding default limit of [1000]", is
harmless.) Use the save icon above the chart, next to the pencil, to save it with the title **p95 latency per minute**
to a **new** dashboard, and choose **Save and go to dashboard**. On the dashboard, click **Save**, name it
**HealthRiskAI service health**, and turn on **Store time with dashboard**. Then go back to Discover for the next
panel.

**D4. Add two more panels** the same way. Save each to the **existing** dashboard, and click **Save** on the dashboard
after each one; otherwise the panel stays an unsaved change.

Availability (the share of monitoring rounds in which the API answered its health check), as a single number:

```sql
FROM healthriskai-checks
| WHERE api_up IS NOT NULL
| STATS rounds = COUNT(*), up = SUM(api_up)
| EVAL availability_pct = ROUND(100.0 * up / rounds, 1)
| KEEP availability_pct
```

Drift distance per monitored feature, per round (in the chart editor, the pencil, change the chart type to **Line** so
the three features aren't stacked):

```sql
FROM healthriskai-checks
| STATS chronic = MAX(drift_chronic_share), telehealth = MAX(drift_telehealth_share), size = MAX(drift_series_size)
    BY round = BUCKET(@timestamp, 5 minutes)
| SORT round
```

**D5. Open the dashboard** (menu > **Dashboards** > **HealthRiskAI service health**) and set it to refresh every
minute (the calendar icon > **Refresh every** > 60 seconds). Keep it open in a browser tab for Part F. The fourth
panel, failed requests, is added in Part F once there are failures to show.

> Kibana can send alerts by email itself, but its email connector needs a paid Elastic license. That's why this
> course keeps the alert rules in a file and has Airflow evaluate them: the rules are code you can review, test, and
> commit, and everything stays open source.

---

## Part E. Look at the monitoring DAG in Airflow

**E1. Find the DAG.** Open <http://localhost:8090> and sign in as `admin` / `healthriskai-lab`. Open **Dags** and click
**healthriskai_monitoring**. It's switched on (unpaused) and runs every 5 minutes (`*/5 * * * *`).

**E2. Look at a run.** In the grid on the left, each column is one run and each row a task. Click the latest run: its
**Task Instances** tab lists three tasks, all green:

- `check_api` and `check_drift` run side by side. One measures the API (health check plus the last 5 minutes of the
  audit log, read from Elasticsearch); the other runs the Evidently drift check.
- `evaluate_and_alert` runs after both, **even if one of them failed** (its trigger rule is `all_done`), so a broken
  check can't silence the others. It compares every metric with the rules and sends the emails.

**E3. Read a run's log.** Click the `evaluate_and_alert` task, then **Logs**. You see the round's summary, starting
with "Monitoring round summary": each rule, its severity, the value measured, the limit, and `ok` or `FIRING`. **Take a
screenshot of this log.**

**E4. Read the rules.** Open `monitoring\alert_rules.yaml` in a text editor (for example
`notepad monitoring\alert_rules.yaml`). There are seven rules, in two tiers:

| Rule | Severity | Fires when |
|---|---|---|
| `api_down` | critical | the API doesn't answer `GET /health` |
| `latency_slo_breach` | warning | p95 latency of `/predict` > 150 ms (the Lab 10 target) |
| `latency_critical` | critical | p95 latency of `/predict` > 200 ms |
| `prediction_error_rate` | critical | more than 2% of `/predict` requests fail (any status but 200 or 401) |
| `unauthorized_requests` | warning | 5 or more requests with a missing or wrong API key |
| `data_drift` | critical | the newest batch scores over 0.25 on any monitored feature |
| `monitor_check_failed` | warning | one of the round's checks couldn't run, so the round is incomplete |

The latency and error-rate rules wait for at least 20 requests in the 5-minute window, so a handful of requests can't
set them off. A rule emails once when it starts firing, and once more (RESOLVED) when it clears; it doesn't send the
same alert every 5 minutes. If a check fails, the round still evaluates the other rules and sends their alerts, and
the run shows red in Airflow. If Mailpit can't be reached, the alert is still recorded, the email is tried again at the
next round, and the run shows red.

You can also run one round yourself at any time, without sending anything:

```powershell
docker compose exec airflow python labs/lab11/monitor.py --dry-run
```

If no traffic has reached the API in the last 5 minutes, the latency and error-rate rules say `no data` in place of
`ok`; that is expected.

---

## Part F. Test the alerts

Each test below breaks one thing, waits for the next monitoring round, and checks the inbox. Rounds start every 5
minutes on the clock (:00, :05, :10, and so on), so each test takes up to 5 minutes. **Write down the time you start
each test** (PowerShell: `Get-Date -Format T`) and the time the email arrives: Part F5 asks for the detection time.

Keep Mailpit (<http://localhost:8025>) open in one browser tab and the Kibana dashboard in another.

**F1. The API goes down.**

```powershell
docker compose stop api
```

**Keep the API stopped until the email arrives.** The monitor only checks at the next round, so if you start the API
again sooner, no round sees it down. At the next round, Mailpit gets **[CRITICAL] HealthRiskAI: api_down (api_up = 0)**.
Open it: it says what fired, when it was first seen, and what to check. Only then bring the API back:

```powershell
docker compose start api
```

The API takes about a minute to load the models. At the first round after that, you get **[RESOLVED] HealthRiskAI:
api_down (api_up = 1)**, about 5 minutes after the first email. **Take a screenshot of the two emails.**

**F2. Bad requests.** This sends 6 minutes of traffic in which 20% of the requests have a negative visit count, which
the API refuses with 422. Six minutes makes sure a round falls inside the traffic:

```powershell
docker compose exec api python labs/lab11/traffic.py --minutes 6 --bad-share 0.2
```

While it runs, Mailpit gets **[CRITICAL] HealthRiskAI: prediction_error_rate** (about 20%, against a limit of 2%). After
the traffic stops, the error rate falls back
and the next round with enough traffic sends **RESOLVED** (run `traffic.py` once more with no options if you want to
see it).

**F3. Wrong API keys.**

```powershell
docker compose exec api python labs/lab11/traffic.py --wrong-key 10
```

You should see `Sent 10 requests with a wrong API key. Status codes: [401]`, and after the next round
**[WARNING] HealthRiskAI: unauthorized_requests (unauthorized_count = 10)**. A burst of wrong keys can mean a
misconfigured client, or someone guessing; either way, someone should look.

**Finish the dashboard.** Now there are failures to show. In Discover, filter on `log_type : "api" and status >= 400`
to see the refused requests. Then, in ES|QL, add the fourth panel to the existing dashboard (and click **Save** on the
dashboard), titled **Failed requests by status**:

```sql
FROM healthriskai-api
| WHERE status != 200
| STATS requests = COUNT(*) BY minute = BUCKET(@timestamp, 1 minute), status
| SORT minute
```

**Take a screenshot of the dashboard** with all four panels.

**F4. Data drift.** This hands the monitor a copy of the newest month with the same coding change Lab 9 simulated
(chronic share +0.25, telehealth tripled):

```powershell
docker compose exec airflow python labs/lab11/inject_drift.py
```

It prints the time it wrote the batch. Within 5 minutes you get **[CRITICAL] HealthRiskAI: data_drift
(max_drift_distance = 0.605)**: telehealth scores 0.605 and chronic share 0.193, against the limit of 0.25. The
drift panel on the dashboard jumps, and `data\monitoring\drift_report.html` (open it in your browser) shows each
feature's distribution before and after. Then take the batch away:

```powershell
docker compose exec airflow python labs/lab11/inject_drift.py --clear
```

The next round checks the real newest month again (0.168) and sends **RESOLVED**. **Take a screenshot of the drift
alert email.**

**F5. Measure detection time.** For each test, subtract the time you started it from the time the FIRING email
arrived (Mailpit shows the time of each email). Fill in a table like this one:

| Test | Problem started | Alert arrived | Detection time |
|---|---|---|---|
| F1 API down | | | |
| F2 bad requests | | | |
| F3 wrong keys | | | |
| F4 drift | | | |

With a round every 5 minutes, every detection time should be under 5½ minutes, well inside a 15-minute target. To
detect faster, you would run the DAG more often; the cost is more load on Elasticsearch and more chances of an alert
on a brief blip.

> **Try it (optional): test the latency rules.** In `monitoring\alert_rules.yaml`, change the `latency_slo_breach`
> value from `150` to `1` and save. Run `traffic.py` with no options and wait for a round: you get a
> **[WARNING] latency_slo_breach**. Then put `150` back and save, and the next round with traffic sends RESOLVED.
> Don't commit the changed limit.

---

## Part G. Reconstruct the incidents from the logs

An incident review asks what happened, when, for how long, and who was affected. Everything you need is in
Elasticsearch. In Kibana Discover, with ES|QL, run:

```sql
FROM healthriskai-alerts
| KEEP @timestamp, event, rule, severity, observed, `limit`, first_seen
| SORT @timestamp
```

This is the alert timeline: each FIRING with its RESOLVED. For the bad-request incident, count the refused requests
minute by minute:

```sql
FROM healthriskai-api
| WHERE status == 422
| STATS refused = COUNT(*) BY minute = BUCKET(@timestamp, 1 minute)
| SORT minute
```

And for the wrong keys:

```sql
FROM healthriskai-api
| WHERE status == 401
| STATS attempts = COUNT(*), first_attempt = MIN(@timestamp), last_attempt = MAX(@timestamp)
```

**Write a short incident note for one of the Part F incidents** (half a page): what failed, when it started and
ended, how long it took to detect, how many requests were affected, and what you would change. Use the query results
as evidence. **Take a screenshot of the alert timeline.**

> **Compliance.** The logs are the audit trail: they show who was served by which model version and when, which alerts
> fired, and when they cleared. They hold no feature values and no patient identifiers, so they can be kept and
> searched without becoming a second copy of the licensed data. In Lesson 12 you'll add TLS and look at how long logs
> should be kept.

---

## Part H. Stop the infrastructure

```powershell
docker compose down
```

The logs in Elasticsearch, the Kibana dashboard, and Airflow's run history are kept in Docker volumes. The monitoring
files stay in `data\monitoring` (they are not committed to Git).

---

## What to submit

A **PowerPoint presentation or a 10 to 15 minute video** that demonstrates your monitoring and closes Sprint 2,
including:

1. The monitoring tests, all passing (Part C), with one sentence on least privilege.
2. Your Kibana dashboard (Part D) and the Airflow run log (Part E).
3. The alert emails from Part F (API down and resolved, error rate, wrong keys, drift) and your detection-time table.
4. Your incident note (Part G), with the alert timeline.
5. **Sprint 2 review and retrospective** (one page): what Sprint 2 delivered across Labs 9 to 11 (automated
   retraining with drift checks, the prediction API, monitoring and alerting), what went well, what didn't, and the
   **monitoring backlog for Sprint 3**: at least three items you would add before real go-live (for example, TLS on
   every service, alerting by a paging service instead of email, a check that the data feed arrived on time, keeping
   logs for a set period, monitoring the model's accuracy once actual visit counts arrive).

---

## Command summary

| Command | What it does |
|---|---|
| `docker compose up -d --build api airflow filebeat kibana-setup mailpit` (with `COMPOSE_PROFILES=ml,serve,monitor`) | Start the API and the monitoring stack |
| <http://localhost:5601> | Kibana (`analyst` / `analyst-lab`) |
| <http://localhost:8090> | Airflow (`admin` / `healthriskai-lab`) |
| <http://localhost:8025> | Mailpit, the alert inbox |
| `docker compose exec api python labs/lab11/traffic.py` | Send 2 minutes of normal traffic (`--bad-share 0.2`, `--wrong-key 10` for the tests) |
| `docker compose exec airflow python labs/lab11/test_monitoring.py` | Monitoring tests |
| `docker compose exec airflow python labs/lab11/monitor.py --dry-run` | Run one monitoring round without sending anything |
| `docker compose exec airflow python labs/lab11/inject_drift.py` | Inject drift (`--clear` to remove it) |
| `docker compose logs filebeat` (or `airflow`, `elasticsearch`, `kibana`) | A service's own log, if something goes wrong |

Sprint 2 ends with this lab. Sprint 3 starts in Lab 12.
