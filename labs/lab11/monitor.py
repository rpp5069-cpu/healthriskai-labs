"""Lab 11: the HealthRiskAI monitor. Measures the system, checks the alert rules, and emails alerts.

Airflow runs these checks every 5 minutes (labs/lab11/dags/healthriskai_monitoring.py). You can also run one round
yourself, from the repository folder, with the monitor profile on:
    docker compose exec airflow python labs/lab11/monitor.py
    docker compose exec airflow python labs/lab11/monitor.py --dry-run      # measure and evaluate, send nothing

One round has three steps:
  1. Measure the prediction API: is it up (GET /health), and what do the last 5 minutes of its audit log say
     (requests, p95 latency, failed requests, requests with a wrong API key)? The audit log is read from
     Elasticsearch, where Filebeat ships it.
  2. Check the newest data batch for drift against the previous 12 months, with Evidently.
  3. Compare every metric with monitoring/alert_rules.yaml. A rule that starts firing sends one email to Mailpit;
     a rule that stops firing sends a RESOLVED email. A rule that keeps firing sends nothing more. A rule that could
     not be checked (no data, or too little traffic) keeps its last state until a round can check it.

Every round is written to data/monitoring/checks.jsonl, and every alert to data/monitoring/alerts.jsonl. Filebeat
ships both to Elasticsearch, so Kibana shows the measurements and the alerts next to the API's own log.
"""
import argparse
import json
import os
import smtplib
import sys
import time
from email.message import EmailMessage

import numpy as np
import pandas as pd
import requests
import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "labs", "lab07"))
import contract  # noqa: E402

ES_URL = os.environ.get("HEALTHRISKAI_ES_URL", "http://elasticsearch:9200")
ES_AUTH = (os.environ.get("HEALTHRISKAI_ES_USER", "lab11_monitor"),
           os.environ.get("HEALTHRISKAI_ES_PASSWORD", "monitor-lab"))
API_URL = os.environ.get("HEALTHRISKAI_API", "http://api:8000")
SMTP_HOST = os.environ.get("HEALTHRISKAI_SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("HEALTHRISKAI_SMTP_PORT", "1025"))
ALERT_FROM = os.environ.get("HEALTHRISKAI_ALERT_FROM", "monitor@healthriskai.local")
ALERT_TO = os.environ.get("HEALTHRISKAI_ALERT_TO", "oncall@healthriskai.local")
RULES = os.path.join(ROOT, "monitoring", "alert_rules.yaml")
OUT = os.path.join(ROOT, "data", "monitoring")
CHECKS_LOG = os.path.join(OUT, "checks.jsonl")
ALERTS_LOG = os.path.join(OUT, "alerts.jsonl")
STATE = os.path.join(OUT, "alert_state.json")
INCOMING = os.path.join(OUT, "incoming", "batch.csv")      # written by inject_drift.py
FEATURES = os.path.join(ROOT, contract.LOCAL_FEATURES)     # the Lab 7 feature table (data/ml/ml_features.csv)
API_INDEX = "healthriskai-api"                             # the data stream Filebeat writes the audit log to

# The same case-mix features Lab 9 checks: they stay stable from month to month unless something changes in the data.
MONITORED = ["chronic_share", "telehealth_share", "series_size"]
TRAFFIC_RULE_METRICS = {"p95_latency_ms", "error_rate"}    # these wait for min_requests
HINTS = {
    "api_down": "Check the container: docker compose ps api   and its log: docker compose logs --tail 50 api",
    "latency_slo_breach": "Open the Kibana dashboard and look at latency over time. Is the laptop busy?",
    "latency_critical": "Open the Kibana dashboard and look at latency over time. Is the laptop busy?",
    "prediction_error_rate": "In Kibana Discover, filter on  status >= 400 and not status : 401  to see the failures.",
    "unauthorized_requests": "In Kibana Discover, filter on  status : 401  to see when and where the requests came from.",
    "data_drift": "Open data/monitoring/drift_report.html and compare the batch with the reference months.",
    "monitor_check_failed": "In Airflow, open the latest run of healthriskai_monitoring and read the red task's log.",
}


def now_utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def load_rules(path=RULES):
    with open(path, encoding="utf-8") as f:
        rules = yaml.safe_load(f)
    for r in rules["rules"]:
        missing = {"name", "severity", "metric", "op", "value"} - set(r)
        if missing:
            raise ValueError(f"rule {r.get('name', '?')} is missing {sorted(missing)}")
        if r["op"] not in (">", ">=", "<", "<="):
            raise ValueError(f"rule {r['name']}: op must be one of > >= < <=")
    return rules


# ---------- Step 1: the prediction API ----------
def check_api_health():
    """api_up is 1 if GET /health answers within 5 seconds, 0 if it does not."""
    try:
        r = requests.get(f"{API_URL}/health", timeout=5)
        r.raise_for_status()
        return {"api_up": 1, "serving": r.json().get("models", {})}
    except Exception as e:  # any failure means the dashboard cannot get predictions
        return {"api_up": 0, "api_error": type(e).__name__}


def api_window_stats(minutes):
    """Request count, p95 latency, failed requests, and wrong-key requests in the last few minutes, from Elasticsearch.

    This is a log-based metric: Elasticsearch turns the audit log lines into numbers with one aggregation query.
    """
    body = {
        "size": 0,
        "query": {"range": {"@timestamp": {"gte": f"now-{minutes}m"}}},
        "aggs": {
            "predict": {
                "filter": {"term": {"path": "/predict"}},
                "aggs": {
                    "p95": {"percentiles": {"field": "latency_ms", "percents": [95]}},
                    "failed": {"filter": {"bool": {"must_not": [{"terms": {"status": [200, 401]}}]}}},
                },
            },
            "unauthorized": {"filter": {"term": {"status": 401}}},
        },
    }
    r = requests.post(f"{ES_URL}/{API_INDEX}/_search", json=body, auth=ES_AUTH, timeout=15)
    if r.status_code == 404:   # the data stream does not exist yet: no request has been shipped
        return {"requests": 0, "p95_latency_ms": None, "error_rate": None, "unauthorized_count": 0}
    r.raise_for_status()
    aggs = r.json()["aggregations"]
    n = aggs["predict"]["doc_count"]
    p95 = aggs["predict"]["p95"]["values"].get("95.0")
    failed = aggs["predict"]["failed"]["doc_count"]
    return {"requests": n,
            "p95_latency_ms": round(p95, 1) if n and p95 is not None else None,
            "error_rate": round(failed / n, 4) if n else None,
            "failed_requests": failed,
            "unauthorized_count": aggs["unauthorized"]["doc_count"]}


def check_api(minutes):
    metrics = check_api_health()
    try:
        metrics.update(api_window_stats(minutes))
    except requests.RequestException as e:   # Elasticsearch is down: still report whether the API is up
        print(f"WARNING: could not read the audit log from Elasticsearch ({type(e).__name__}).")
        metrics.update({"requests": None, "p95_latency_ms": None, "error_rate": None, "unauthorized_count": None,
                        "es_error": type(e).__name__})
    return metrics


# ---------- Step 2: data drift ----------
def monitored(df):
    return pd.DataFrame({"chronic_share": df["chronic_share"], "telehealth_share": df["telehealth_share"],
                         "series_size": np.log1p(df["visits_avg_3"])}).reset_index(drop=True)


def load_batches(features_path=FEATURES, incoming_path=INCOMING):
    """The newest batch and the 12 months before it. A file from inject_drift.py replaces the newest month."""
    if not os.path.exists(features_path):
        raise SystemExit(f"{features_path} not found: run labs/lab07/build_features.py first (Lab 7).")
    df = pd.read_csv(features_path, parse_dates=["service_month"])
    if os.path.exists(incoming_path):
        batch = pd.read_csv(incoming_path, parse_dates=["service_month"])
        label = f"{batch['service_month'].max():%Y-%m} (incoming file)"
    else:
        batch = df[df["service_month"] == df["service_month"].max()]
        label = f"{batch['service_month'].max():%Y-%m} (newest month)"
    month = batch["service_month"].max()
    reference = df[(df["service_month"] < month) & (df["service_month"] >= month - pd.DateOffset(months=12))]
    return reference, batch, label


def drift_distances(reference, batch, report_path=None):
    """Evidently's Wasserstein distance for each monitored feature, scaled by the spread of the reference months.

    0 means the batch looks like the reference months; larger numbers mean a bigger shift. Rows with no visits have
    no shares, and Evidently leaves those empty values out.
    """
    import warnings
    warnings.filterwarnings("ignore")
    from evidently import DataDefinition, Dataset, Report
    from evidently.presets import DataDriftPreset

    definition = DataDefinition(numerical_columns=MONITORED)
    snapshot = Report([DataDriftPreset(method="wasserstein")]).run(
        reference_data=Dataset.from_pandas(monitored(reference), data_definition=definition),
        current_data=Dataset.from_pandas(monitored(batch), data_definition=definition))
    distances = {}
    for m in snapshot.dict()["metrics"]:
        for col in MONITORED:
            if m["metric_name"].startswith("ValueDrift") and f"column={col}," in m["metric_name"]:
                distances[col] = round(float(m["value"]), 3)
    if report_path:
        os.makedirs(os.path.dirname(report_path), exist_ok=True)
        snapshot.save_html(report_path)
    return distances


def check_drift():
    reference, batch, label = load_batches()
    distances = drift_distances(reference, batch, os.path.join(OUT, "drift_report.html"))
    return {"drift_batch": label, "drift_rows": len(batch), "drift_distances": distances,
            "max_drift_distance": max(distances.values()) if distances else None}


# ---------- Step 3: rules and alerts ----------
def compare(x, op, limit):
    return {">": x > limit, ">=": x >= limit, "<": x < limit, "<=": x <= limit}[op]


def evaluate(metrics, rules):
    """One result per rule: firing, ok, or why it was not checked."""
    results = []
    for r in rules["rules"]:
        x = metrics.get(r["metric"])
        if x is None:
            status = "no data"
        elif r["metric"] in TRAFFIC_RULE_METRICS and (metrics.get("requests") or 0) < rules.get("min_requests", 0):
            status = "not enough traffic"
        else:
            status = "FIRING" if compare(x, r["op"], r["value"]) else "ok"
        results.append({**r, "observed": x, "status": status})
    return results


def read_state():
    try:
        with open(STATE, encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def send_email(subject, body):
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = ALERT_FROM, ALERT_TO, subject
    msg.set_content(body)
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as s:
        s.send_message(msg)


def alert_text(event, r, metrics, first_seen, now):
    what = r.get("description", "")
    if event == "RESOLVED":   # the description says what fired; make clear it no longer holds
        what = f"Cleared. This rule fired because: {what[0].lower() + what[1:]}" if what else "Cleared."
    lines = [f"{event}: {r['name']} ({r['severity']})", "", what, "",
             f"Metric:      {r['metric']} = {r['observed']}   (rule: {r['op']} {r['value']})",
             f"First seen:  {first_seen}", f"This check:  {now}"]
    if r["metric"] == "max_drift_distance":
        lines.append(f"Batch:       {metrics.get('drift_batch')}   distances: {metrics.get('drift_distances')}")
    elif r["metric"] in TRAFFIC_RULE_METRICS or r["metric"] == "unauthorized_count":
        lines.append(f"Window:      last {metrics.get('window_minutes')} minutes, "
                     f"{metrics.get('requests')} /predict requests")
    lines += ["", f"What to check: {HINTS.get(r['name'], 'See the Lab 11 README.')}",
              "Kibana: http://localhost:5601   Airflow: http://localhost:8090"]
    return "\n".join(lines)


def notify(results, metrics, now, dry_run=False):
    """Email a rule when it starts firing and when it stops. Returns the alert events."""
    state, events = read_state(), []
    for r in results:
        entry = state.get(r["name"])
        announced = entry is not None and entry.get("emailed", True)   # its FIRING email went out
        pending = entry is not None and not announced                  # it fired, but the email could not be sent yet
        if r["status"] == "FIRING" and not announced:
            event, first_seen = "FIRING", entry["since"] if pending else now   # keep the time it first fired
        elif r["status"] == "ok" and announced:
            event, first_seen = "RESOLVED", entry["since"]
        elif r["status"] == "ok" and pending:   # cleared before anyone was told: nothing to resolve
            state.pop(r["name"])
            continue
        else:
            continue
        tag = "RESOLVED" if event == "RESOLVED" else r["severity"].upper()
        subject = f"[{tag}] HealthRiskAI: {r['name']} ({r['metric']} = {r['observed']})"
        entry = {"time": now, "event": event, "rule": r["name"], "severity": r["severity"],
                 "metric": r["metric"], "observed": r["observed"], "limit": r["value"], "first_seen": first_seen,
                 "emailed": False}
        if not dry_run:
            try:
                send_email(subject, alert_text(event, r, metrics, first_seen, now))
                entry["emailed"] = True
            except OSError as e:   # Mailpit is down: record the alert, and try the email again next round
                entry["email_error"] = type(e).__name__
                print(f"WARNING: could not email the {event} alert for {r['name']} ({type(e).__name__}).")
            if entry["emailed"] and event == "FIRING":
                state[r["name"]] = {"since": first_seen, "severity": r["severity"]}
            elif entry["emailed"]:
                state.pop(r["name"])
            elif event == "FIRING":   # remember when it first fired, so the email sent later shows that time
                state[r["name"]] = {"since": first_seen, "severity": r["severity"], "emailed": False}
        events.append(entry)
    if not dry_run:
        os.makedirs(OUT, exist_ok=True)
        with open(STATE, "w", encoding="utf-8") as f:
            json.dump(state, f)
        with open(ALERTS_LOG, "a", encoding="utf-8") as f:
            for e in events:
                f.write(json.dumps(e) + "\n")
    return events


def record(metrics, results, events, now):
    """One line per round in checks.jsonl, with flat fields so Kibana can chart them."""
    entry = {"time": now,
             **{k: v for k, v in metrics.items() if not isinstance(v, dict)},
             **{f"drift_{k}": v for k, v in metrics.get("drift_distances", {}).items()},
             "firing": [r["name"] for r in results if r["status"] == "FIRING"],
             "alerts_sent": len([e for e in events if e["emailed"]])}
    os.makedirs(OUT, exist_ok=True)
    with open(CHECKS_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")


def evaluate_and_alert(api_metrics, drift_metrics, dry_run=False):
    """Step 3, also used by the Airflow DAG. Either input may be None if its check failed."""
    rules = load_rules()
    failed = [name for name, m in (("check_api", api_metrics), ("check_drift", drift_metrics)) if m is None]
    metrics = {"window_minutes": rules["window_minutes"], **(api_metrics or {}), **(drift_metrics or {}),
               "check_failures": len(failed), "checks_failed": failed}
    now = now_utc()
    results = evaluate(metrics, rules)
    events = notify(results, metrics, now, dry_run)
    if not dry_run:
        record(metrics, results, events, now)
    return metrics, results, events


def print_round(metrics, results, events, dry_run, emit=print):
    """Print the round's summary (or pass each line to emit, as the Airflow DAG does for its task log)."""
    emit(f"\n================ Lab 11: monitoring round at {now_utc()} ================")
    up = metrics.get("api_up")
    emit(f"  API up                         {'not checked' if up is None else ('yes' if up else 'NO')}")
    emit(f"  /predict requests, last {metrics['window_minutes']} min   {metrics.get('requests')}")
    emit(f"  p95 latency                    {metrics.get('p95_latency_ms')} ms")
    emit(f"  error rate                     {metrics.get('error_rate')}")
    emit(f"  wrong-key requests (401)       {metrics.get('unauthorized_count')}")
    emit(f"  drift batch                    {metrics.get('drift_batch')}")
    for col, d in (metrics.get("drift_distances") or {}).items():
        emit(f"    {col:<26} {d}")
    emit("-" * 74)
    for r in results:
        emit(f"  {r['name']:<24} {r['severity']:<9} {str(r['observed']):>10} {r['op']} {r['value']:<6} {r['status']}")
    emit("-" * 74)
    if events:
        for e in events:
            if e["emailed"]:
                sent = "emailed"
            elif "email_error" in e:   # Mailpit could not be reached; the email is tried again next round
                sent = f"NOT SENT ({e['email_error']}); will retry next round"
            else:
                sent = "not sent (dry run)"
            emit(f"  {e['event']:<9} {e['rule']:<24} {sent}")
    else:
        emit("  No new alerts and nothing resolved in this round.")
    emit("=" * 74)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--dry-run", action="store_true", help="measure and evaluate, but send and record nothing")
    args = p.parse_args()
    rules = load_rules()
    api_metrics = check_api(rules["window_minutes"])
    drift_metrics = check_drift()
    metrics, results, events = evaluate_and_alert(api_metrics, drift_metrics, args.dry_run)
    print_round(metrics, results, events, args.dry_run)


if __name__ == "__main__":
    main()
