#!/bin/bash
# Lab 11: one-time security and index setup for Elasticsearch. The elastic-setup container runs this and exits.
# Running it again is safe: every step replaces what an earlier run created.
#
#   kibana_system   the built-in user Kibana connects as (password set here)
#   lab11_writer    Filebeat: may add documents to healthriskai-* indices, nothing else
#   lab11_monitor   the Airflow monitor: may read healthriskai-* indices, nothing else
#   analyst         you, in Kibana: may read healthriskai-* indices and use Kibana, but not change Elasticsearch
set -euo pipefail
ES=http://elasticsearch:9200
AUTH="elastic:${ELASTIC_PASSWORD}"

put() {   # put <path> <json>: send a PUT or POST and stop if Elasticsearch says no
  local method=$1 path=$2 body=$3
  local code
  code=$(curl -s -o /tmp/out.json -w '%{http_code}' -u "$AUTH" -X "$method" -H 'Content-Type: application/json' \
         "$ES$path" -d "$body")
  if [ "$code" -ge 300 ]; then echo "FAILED $method $path ($code): $(cat /tmp/out.json)"; exit 1; fi
  echo "ok  $method $path"
}

echo "Waiting for Elasticsearch..."
until curl -s -u "$AUTH" "$ES/_cluster/health?wait_for_status=yellow&timeout=5s" | grep -q '"status"'; do sleep 3; done

put POST /_security/user/kibana_system/_password "{\"password\":\"${KIBANA_PASSWORD}\"}"

put PUT /_security/role/healthriskai_writer '{
  "cluster": ["monitor", "read_ilm", "read_pipeline"],
  "indices": [{"names": ["healthriskai-*"], "privileges": ["create_doc", "create_index", "auto_configure", "view_index_metadata"]}]
}'
put PUT /_security/role/healthriskai_reader '{
  "indices": [{"names": ["healthriskai-*"], "privileges": ["read", "view_index_metadata"]}]
}'
put PUT /_security/role/healthriskai_analyst '{
  "indices": [{"names": ["healthriskai-*"], "privileges": ["read", "view_index_metadata"]}],
  "applications": [{"application": "kibana-.kibana", "privileges": ["all"], "resources": ["*"]}]
}'

put POST /_security/user/lab11_writer  "{\"password\":\"${WRITER_PASSWORD}\",\"roles\":[\"healthriskai_writer\"]}"
put POST /_security/user/lab11_monitor "{\"password\":\"${MONITOR_PASSWORD}\",\"roles\":[\"healthriskai_reader\"]}"
put POST /_security/user/analyst       "{\"password\":\"${ANALYST_PASSWORD}\",\"roles\":[\"healthriskai_analyst\"]}"

# Every log line carries its time as text: "time" (the API, the monitor) or "timestamp" (Lab 9's alerts).
# This pipeline turns it into @timestamp, the field Kibana puts on the time axis.
put PUT /_ingest/pipeline/healthriskai-logs '{
  "description": "Lab 11: set @timestamp from the time field of each log line",
  "processors": [
    {"date": {"if": "ctx.time != null", "field": "time", "formats": ["ISO8601"], "target_field": "@timestamp"}},
    {"date": {"if": "ctx.time == null && ctx.timestamp != null", "field": "timestamp", "formats": ["ISO8601"],
              "target_field": "@timestamp"}}
  ]
}'

# Field types for every healthriskai-* index, so numbers are numbers and paths can be filtered exactly.
put PUT /_index_template/healthriskai '{
  "index_patterns": ["healthriskai-*"],
  "priority": 200,
  "template": {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "default_pipeline": "healthriskai-logs"},
    "mappings": {
      "dynamic_templates": [{"strings": {"match_mapping_type": "string", "mapping": {"type": "keyword"}}}],
      "properties": {
        "@timestamp": {"type": "date"},
        "time": {"type": "keyword"}, "timestamp": {"type": "keyword"},
        "log_type": {"type": "keyword"}, "path": {"type": "keyword"}, "method": {"type": "keyword"},
        "status": {"type": "integer"}, "rows": {"type": "integer"}, "latency_ms": {"type": "float"},
        "requests": {"type": "integer"}, "p95_latency_ms": {"type": "float"}, "error_rate": {"type": "float"},
        "unauthorized_count": {"type": "integer"}, "api_up": {"type": "integer"},
        "max_drift_distance": {"type": "float"}, "drift_chronic_share": {"type": "float"},
        "drift_telehealth_share": {"type": "float"}, "drift_series_size": {"type": "float"},
        "observed": {"type": "float"}, "limit": {"type": "float"}
      }
    }
  }
}'
echo "Elasticsearch setup finished."
