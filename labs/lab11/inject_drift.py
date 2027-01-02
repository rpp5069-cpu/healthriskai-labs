"""Lab 11, failure test: hand the monitor a shifted data batch, then take it away again.

Run from the repository folder, with the monitor profile on:
    docker compose exec airflow python labs/lab11/inject_drift.py            # write the shifted batch
    docker compose exec airflow python labs/lab11/inject_drift.py --clear    # remove it

The shifted batch is the newest month of the Lab 7 feature table with the same coding change Lab 9 simulates:
more visits recorded as chronic (+0.25) and telehealth visits tripling. It is written to
data/monitoring/incoming/batch.csv, and the next monitoring round checks it in place of the newest month.
The file holds aggregated monthly counts only, and data/ is not committed.
"""
import argparse
import os
import time

import pandas as pd

import monitor


def simulate_shift(batch):
    """The Lab 9 coding change (labs/lab09/pipeline.py), copied here so this script needs no MLflow."""
    batch = batch.copy()
    batch["chronic_share"] = (batch["chronic_share"] + 0.25).clip(upper=1)
    batch["telehealth_share"] = (batch["telehealth_share"] * 3).clip(upper=1)
    return batch


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--clear", action="store_true", help="remove the shifted batch")
    args = p.parse_args()
    if args.clear:
        if os.path.exists(monitor.INCOMING):
            os.remove(monitor.INCOMING)
            print(f"Removed {os.path.relpath(monitor.INCOMING, monitor.ROOT)}. "
                  "The next round checks the newest month again.")
        else:
            print("There is no shifted batch to remove.")
        return
    df = pd.read_csv(monitor.FEATURES, parse_dates=["service_month"])
    newest = df[df["service_month"] == df["service_month"].max()]
    os.makedirs(os.path.dirname(monitor.INCOMING), exist_ok=True)
    simulate_shift(newest).to_csv(monitor.INCOMING, index=False)
    print(f"Wrote a shifted copy of {newest['service_month'].max():%Y-%m} ({len(newest)} rows) to "
          f"{os.path.relpath(monitor.INCOMING, monitor.ROOT)}")
    print(f"Injected at {time.strftime('%H:%M:%S UTC', time.gmtime())}. Write this time down: Part D compares it with "
          "the time the alert email arrives.")


if __name__ == "__main__":
    main()
