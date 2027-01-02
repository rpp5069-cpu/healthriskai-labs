#!/bin/bash
# Lab 11: creates the Kibana data view "HealthRiskAI logs" for the healthriskai-* indices. The kibana-setup container
# runs this once and exits. Running it again is safe: the data view is replaced.
set -euo pipefail
code=$(curl -s -o /tmp/out.json -w '%{http_code}' -u "elastic:${ELASTIC_PASSWORD}" -X POST \
  -H 'kbn-xsrf: true' -H 'Content-Type: application/json' http://kibana:5601/api/data_views/data_view -d '{
    "override": true,
    "data_view": {"id": "healthriskai-logs", "name": "HealthRiskAI logs", "title": "healthriskai-*",
                  "timeFieldName": "@timestamp"}
  }')
if [ "$code" -ge 300 ]; then echo "FAILED to create the data view ($code): $(cat /tmp/out.json)"; exit 1; fi
echo "ok  Kibana data view: HealthRiskAI logs (healthriskai-*)"
