"""Lab 11, Part C: test the monitoring stack for security, data flow, scheduling, and correct drift decisions.

Run from the repository folder, with the serve and monitor profiles on, after sending some traffic (Part B5):
    docker compose exec airflow python labs/lab11/test_monitoring.py

  - Security: Elasticsearch refuses a request with no user, and each service user can do only its own job
    (Filebeat's user can add documents but not read them; the monitor's user can read but not write).
  - Data flow: the API's audit log is in Elasticsearch, with @timestamp taken from each line's own time.
  - The dashboard query (ES|QL, p95 latency per minute) runs, and Kibana has the HealthRiskAI logs data view.
  - Scheduling: Airflow has the monitoring DAG, unpaused, on a 5-minute schedule, and it has run successfully.
  - Alerting: the rules file is valid, and Mailpit is reachable for alert emails.
  - Drift decisions: the newest real month stays under the drift limit, and the Lab 9 shifted copy goes over it.
"""
import os
import sys
import time

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import monitor  # noqa: E402

ES = monitor.ES_URL
KIBANA = os.environ.get("HEALTHRISKAI_KIBANA_URL", "http://kibana:5601")
MAILPIT = os.environ.get("HEALTHRISKAI_MAILPIT_URL", "http://mailpit:8025")
AIRFLOW = os.environ.get("HEALTHRISKAI_AIRFLOW_URL", "http://localhost:8080")
WRITER = ("lab11_writer", os.environ.get("WRITER_PASSWORD", "writer-lab"))
MONITOR = monitor.ES_AUTH
ANALYST = ("analyst", os.environ.get("ANALYST_PASSWORD", "analyst-lab"))
AIRFLOW_USER = {"username": "admin", "password": os.environ.get("AIRFLOW_PASSWORD", "healthriskai-lab")}
DAG = "healthriskai_monitoring"
results = []


def check(name, ok, detail=""):
    label = f"{name} ({detail})" if detail else name
    results.append(ok)
    print(f"  {label:<70} {'PASS' if ok else 'FAIL'}")


def safely(name, fn):
    try:
        fn()
    except Exception as e:  # report the failure and go on to the next check
        check(name, False, f"{type(e).__name__}: {str(e)[:60]}")


def security():
    anonymous = requests.get(f"{ES}/", timeout=10).status_code
    check("Elasticsearch refuses a request with no user (401)", anonymous == 401, f"got {anonymous}")


def least_privilege():
    write = requests.post(f"{ES}/healthriskai-api/_doc", json={"note": "test"}, auth=MONITOR, timeout=10).status_code
    read = requests.post(f"{ES}/healthriskai-api/_search", json={"size": 0}, auth=WRITER, timeout=10).status_code
    check("Monitor user can read but not write; Filebeat user cannot read", write == 403 and read == 403,
          f"monitor write {write}, writer read {read}")


def audit_log_shipped():
    r = requests.post(f"{ES}/healthriskai-api/_search", auth=MONITOR, timeout=10, json={
        "size": 1, "sort": [{"@timestamp": "desc"}], "track_total_hits": True,
        "aggs": {"statuses": {"terms": {"field": "status"}}}})
    r.raise_for_status()
    body = r.json()
    total = body["hits"]["total"]["value"]
    statuses = sorted(b["key"] for b in body["aggregations"]["statuses"]["buckets"])
    check("API audit log is in Elasticsearch", total > 0, f"{total:,} requests; statuses {statuses}")
    newest = body["hits"]["hits"][0]["_source"] if total else {}
    ts, line_time = newest.get("@timestamp", ""), newest.get("time", "")
    check("@timestamp comes from each line's own time", bool(ts) and ts.startswith(line_time.rstrip("Z")),
          f"newest {line_time}")


def dashboard_query():
    query = ('FROM healthriskai-api | WHERE path == "/predict" '
             '| STATS requests = COUNT(*), p95_ms = PERCENTILE(latency_ms, 95) BY minute = BUCKET(@timestamp, 1 minute) '
             '| SORT minute DESC | LIMIT 5')
    r = requests.post(f"{ES}/_query", json={"query": query}, auth=MONITOR, timeout=20)
    r.raise_for_status()
    rows = r.json()["values"]
    latest = f"latest minute: {rows[0][0]} requests, p95 {round(rows[0][1] or 0)} ms" if rows else "no rows"
    check("Dashboard query (ES|QL p95 per minute) runs", len(rows) > 0, latest)


def data_view():
    r = requests.get(f"{KIBANA}/api/data_views", auth=ANALYST, timeout=20)
    r.raise_for_status()
    titles = [v["title"] for v in r.json()["data_view"]]
    check("Kibana has the HealthRiskAI logs data view (signed in as analyst)", "healthriskai-*" in titles)


def airflow_dag():
    token = requests.post(f"{AIRFLOW}/auth/token", json=AIRFLOW_USER, timeout=10).json()["access_token"]
    head = {"Authorization": f"Bearer {token}"}
    dag = requests.get(f"{AIRFLOW}/api/v2/dags/{DAG}", headers=head, timeout=10).json()
    check("Airflow has the monitoring DAG, unpaused, every 5 minutes",
          dag.get("is_paused") is False and dag.get("timetable_summary") == "*/5 * * * *",
          f"schedule {dag.get('timetable_summary')}")
    runs = requests.get(f"{AIRFLOW}/api/v2/dags/{DAG}/dagRuns", params={"order_by": "-start_date", "limit": 20},
                        headers=head, timeout=10).json()["dag_runs"]
    ok = [r for r in runs if r["state"] == "success"]
    check("The DAG has run successfully", len(ok) > 0, f"{len(ok)} successful of the last {len(runs)} runs")


def rules_and_mail():
    rules = monitor.load_rules()
    names = [r["name"] for r in rules["rules"]]
    check("Alert rules file is valid", len(names) >= 7, f"{len(names)} rules, every {rules['window_minutes']} min")
    r = requests.get(f"{MAILPIT}/api/v1/messages", timeout=10)
    r.raise_for_status()
    check("Mailpit is reachable for alert emails", True, f"{r.json().get('total', 0)} emails in the inbox")


def drift_decisions():
    limit = next(r["value"] for r in monitor.load_rules()["rules"] if r["name"] == "data_drift")
    reference, batch, _ = monitor.load_batches(incoming_path="")       # the newest real month
    real = max(monitor.drift_distances(reference, batch).values())
    import inject_drift
    shifted = max(monitor.drift_distances(reference, inject_drift.simulate_shift(batch)).values())
    check("Newest real month stays under the drift limit", real <= limit, f"{real:.3f} vs {limit}")
    check("Shifted copy (Lab 9 coding change) goes over the drift limit", shifted > limit, f"{shifted:.3f} vs {limit}")


def main():
    print(f"\n================ Lab 11: monitoring tests ({time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}) "
          "================")
    safely("Elasticsearch security", security)
    safely("Least privilege", least_privilege)
    safely("API audit log in Elasticsearch", audit_log_shipped)
    safely("Dashboard query", dashboard_query)
    safely("Kibana data view", data_view)
    safely("Airflow DAG", airflow_dag)
    safely("Rules and Mailpit", rules_and_mail)
    safely("Drift decisions", drift_decisions)
    print("-" * 82)
    print(f"Result: {'ALL CHECKS PASS' if all(results) else f'{results.count(False)} CHECK(S) FAILED'}")
    print("=" * 82)
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
