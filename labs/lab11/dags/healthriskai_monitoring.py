"""Lab 11: the Airflow DAG that runs the HealthRiskAI monitor every 5 minutes.

Three tasks: check the prediction API and data drift side by side, then evaluate the alert rules and send any alerts.
The evaluate task runs even if a check fails (trigger rule all_done), so one broken check cannot silence the others.
It still sends the alerts and records the round, and then fails, so a round with a failed check shows red in Airflow.
The checks themselves are in labs/lab11/monitor.py; this file only schedules them.
"""
import logging
import os
import sys
from datetime import datetime, timedelta

from airflow.sdk import dag, task

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))


@dag(
    dag_id="healthriskai_monitoring",
    schedule="*/5 * * * *",               # every 5 minutes, as in the course stack table
    start_date=datetime(2026, 1, 1),
    catchup=False,                        # do not run the missed rounds since the start date
    max_active_runs=1,                    # one round at a time
    is_paused_upon_creation=False,        # start running as soon as Airflow finds the DAG
    dagrun_timeout=timedelta(minutes=4),
    default_args={"retries": 0},
    tags=["healthriskai", "lab11"],
)
def healthriskai_monitoring():
    # A check that fails is tried up to twice more, a minute apart. Right after Airflow starts, its first tasks can fail
    # before they run (the web server isn't ready yet); the retry catches that. Checks only read, so a retry is safe.
    @task(retries=2, retry_delay=timedelta(seconds=60))
    def check_api():
        import monitor
        return monitor.check_api(monitor.load_rules()["window_minutes"])

    @task(retries=2, retry_delay=timedelta(seconds=60))
    def check_drift():
        import monitor
        return monitor.check_drift()

    @task(trigger_rule="all_done")
    def evaluate_and_alert(api_metrics, drift_metrics):
        import monitor
        metrics, results, events = monitor.evaluate_and_alert(api_metrics, drift_metrics)
        lines = []
        monitor.print_round(metrics, results, events, dry_run=False, emit=lines.append)
        logging.getLogger("airflow.task").info("Monitoring round summary:\n%s", "\n".join(lines))
        unsent = [e["rule"] for e in events if not e["emailed"]]
        if metrics["checks_failed"] or unsent:   # the round is recorded; now mark the run as failed
            raise RuntimeError(f"Check(s) failed: {metrics['checks_failed'] or 'none'}; "
                               f"alert email(s) not sent: {unsent or 'none'}")
        return {"firing": [r["name"] for r in results if r["status"] == "FIRING"],
                "events": [f"{e['event']} {e['rule']}" for e in events]}

    evaluate_and_alert(check_api(), check_drift())


healthriskai_monitoring()
