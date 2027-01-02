# Airflow image for Lab 11: Apache Airflow 3.3.2 plus Evidently, for the monitoring DAG.
# Docker builds it the first time you start the "monitor" profile.
FROM apache/airflow:3.3.2-python3.12

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
