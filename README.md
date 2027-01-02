# HealthRiskAI Labs

Lab files for a graduate healthcare AI capstone. Over the semester you build **HealthRiskAI**, a pipeline that turns healthcare
treatment data into forecasts of patient visits. It uses only free, open-source tools that run together on your own
laptop with Docker.

> **Data.** The labs use the IQVIA National Medical and Treatment Audit (NMTA) extract that your instructor shares
> in Canvas. It is licensed for this course only: keep it in `data/iqvia/` on your own computer, and never commit,
> upload, or share it. This repository contains no IQVIA data and no real patient data.

## Labs

| Lab | What you do | Folder |
|---|---|---|
| Lab 1 | Watch two short videos on Docker and Docker Compose | `labs/lab01` |
| Lab 2 | Install Docker on your computer and complete a test run | `labs/lab02` |
| Lab 3 | Start the course infrastructure; streaming, batch, and hybrid ingestion of the IQVIA data with Kafka and Spark | `labs/lab03` |
| Lab 4 | Run a Sprint 0 ETL pipeline on IQVIA-based patient visits: extract, transform, mask PHI, and load with Spark | `labs/lab04` |
| Lab 5 | Set up the HDFS data lake, profile the raw IQVIA data, and write a Sprint 1 plan | `labs/lab05` |
| Lab 6 | Execute Sprint 1: clean, check compliance, enrich, stream, and test the pipeline end to end | `labs/lab06` |
| Lab 7 | Plan the rest of Sprint 1: inspect the curated data, build the governed feature contract, and (optionally) a MongoDB feature store | `labs/lab07` |
| Lab 8 | Execute Sprint 1 (continued): train, track, and register baseline models in MLflow; check fairness; test end to end | `labs/lab08` |
| Lab 9 | Execute Sprint 2: an automated retraining pipeline with drift detection and champion/challenger promotion | `labs/lab09` |
| Lab 10 | Execute Sprint 2 (continued): serve the models with a FastAPI prediction API, load test it, and roll back | `labs/lab10` |
| Lab 11 | Execute Sprint 2 (continued): monitor the system with Elasticsearch, Kibana, and Airflow, alert on failures and drift, and close the sprint | `labs/lab11` |

Open each lab from the link your instructor posts in Canvas when the lab opens. Work through the labs in order.
Each lab's README has step-by-step instructions, the exact commands to type, and what you should see after each
step.

## What your computer needs

| | Minimum | Recommended |
|---|---|---|
| Operating system | Windows 10/11 (64-bit), a recent macOS, or Linux | Windows 11, macOS on Apple silicon, or Ubuntu 22.04+ |
| Memory (RAM) | 8 GB (Labs 1–3 only) | 16 GB (needed for later labs) |
| CPU | 4 cores | 4+ cores |
| Free disk space | 30 GB | 50 GB |
| Other | Virtualization turned on (Windows), internet access to download images | |

## Getting the files

You need these files on your computer from Lab 2 on. Pick one way:

- **Download ZIP (no Git needed):** on this page, click the green **Code** button, then **Download ZIP**. Unzip it
  into `Documents\healthriskai` and rename the `healthriskai-labs-main` folder to `healthriskai-labs`.
  Lab 2, Part D walks you through it.
- **Git clone (recommended):** install Git from <https://git-scm.com/downloads>, then in a terminal run:

  ```bash
  git clone https://github.com/rpp5069-cpu/healthriskai-labs.git
  cd healthriskai-labs
  ```

  Later, run `git pull` inside the folder to get the next lab's files.

## Repository layout

```
healthriskai-labs/
├── compose.yaml        the course infrastructure: Kafka and Spark from Lab 3 on, HDFS from Lab 5 on,
│                       MLflow (and optionally MongoDB) from Lab 7 on, the prediction API in Lab 10,
│                       monitoring (Elasticsearch, Kibana, Filebeat, Airflow, Mailpit) in Lab 11
├── bin/
│   └── submit.sh       runs a PySpark script on the course Spark cluster
├── data/
│   ├── iqvia/                   put the IQVIA file from Canvas here (never committed)
│   ├── prepare_iqvia.py         checks the IQVIA file and makes the Lab 3 sample
│   └── build_patient_visits.py  Lab 4: IQVIA visits with synthetic patient identities
├── infra/
│   ├── ml/             the Python tools image for Labs 7 and up (MLflow, XGBoost, Evidently, FastAPI, Locust)
│   ├── airflow/        the Airflow image for Lab 11 (Airflow and Evidently)
│   └── elastic/        Lab 11: Elasticsearch users and index setup, Filebeat settings
├── labs/
│   ├── lab01/          Lab 1: preparation videos
│   ├── lab02/          Lab 2: Docker install and test run (compose.yaml, site/)
│   ├── lab03/          Lab 3: Kafka and Spark (streaming, batch, and hybrid ingestion)
│   ├── lab04/          Lab 4: Sprint 0 ETL pipeline
│   ├── lab05/          Lab 5: HDFS data lake, discovery profile, Sprint 1 plan template
│   ├── lab06/          Lab 6: Sprint 1 jobs (Days 1 to 5)
│   ├── lab07/          Lab 7: feature contract, MongoDB feature store, feature and model plan template
│   ├── lab08/          Lab 8: model training, fairness check, integration tests
│   ├── lab09/          Lab 9: retraining pipeline with drift detection, reliability tests
│   ├── lab10/          Lab 10: prediction API, API tests, load test
│   └── lab11/          Lab 11: monitor, Airflow DAG, failure tests, monitoring tests
├── monitoring/
│   └── alert_rules.yaml   Lab 11: the alert rules (thresholds), kept as code
├── scripts/
│   ├── check-docker.ps1   environment check for Windows
│   └── check-docker.sh    environment check for macOS and Linux
└── docs/
    └── troubleshooting.md common problems and fixes
```

## Getting help

Check [`docs/troubleshooting.md`](docs/troubleshooting.md) first. If you're still stuck, post in the course
discussion board with your operating system, the exact command you ran, and the full error message (a screenshot
is fine).
