# Python image for the model labs (Labs 7 and up): the MLflow tracking server, plus XGBoost, Evidently, and the
# MongoDB driver for the training and evaluation scripts. Docker builds it the first time you start the "ml" profile.
FROM python:3.12-slim

# XGBoost needs the OpenMP runtime
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/healthriskai
