"""Lab 10: the HealthRiskAI prediction API (FastAPI), serving the @champion models from the MLflow Model Registry.

Docker Compose starts it in the "api" container (the serve profile) at http://localhost:8000. Interactive docs:
http://localhost:8000/docs

Endpoints:
  GET  /health          is the service up, and which model versions it serves (no key needed)
  GET  /model           the versions served, and the @champion versions in the registry now
  POST /predict         forecasts and high-growth probabilities for up to 500 product and payer-group rows
  POST /admin/reload    load the current @champion versions without stopping the service
  GET  /stats           request count, error count, and latency percentiles since the service started

Every call except /health needs the header X-API-Key. Every request is written to the audit log
(data/serving/requests.jsonl): time, endpoint, status, rows, model versions, and latency. No feature values are logged.

Docker Compose runs the API as 4 worker processes, so it can use several CPU cores. A reload leaves a marker that
every worker checks before it answers, so after /admin/reload all of them serve the new versions. /stats reads the
audit log, so it counts the requests of every worker.
"""
import fcntl
import json
import os
import queue
import sys
import tempfile
import threading
import time
import uuid
from collections import deque
from typing import Literal, Optional

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lab08"))
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from fastapi import Depends, FastAPI, HTTPException, Request  # noqa: E402
from fastapi.security import APIKeyHeader  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402
from pydantic import BaseModel, ConfigDict, Field  # noqa: E402

import models  # noqa: E402
from models import contract  # noqa: E402

API_KEY = os.environ.get("HEALTHRISKAI_API_KEY", "lab10-local-key")  # a local lab key: the API listens on your computer
AUDIT_LOG = os.environ.get("HEALTHRISKAI_AUDIT_LOG", "data/serving/requests.jsonl")
ALIAS = os.environ.get("HEALTHRISKAI_SERVE_ALIAS", "champion")
MAX_ROWS = 500
RUN_DIR = tempfile.gettempdir()                         # inside the container, shared by the workers
RELOAD_MARK = os.path.join(RUN_DIR, "healthriskai-api-reload")
LOCAL_AUDIT = os.path.join(RUN_DIR, "healthriskai-api-audit.jsonl")


class SeriesFeatures(BaseModel):
    """One product and payer group in one month: the Lab 7 feature contract. Unknown fields are rejected."""
    model_config = ConfigDict(extra="forbid")
    product: str = Field(min_length=1, max_length=80)
    payer_group: Literal["COMMERCIAL", "MEDICAID", "MEDICARE", "UNKNOWN"]
    visits: int = Field(ge=0)
    visits_lag_1: int = Field(ge=0)
    visits_lag_2: int = Field(ge=0)
    visits_lag_12: int = Field(ge=0)
    visits_avg_prev_3: float = Field(ge=0)
    visits_avg_3: float = Field(ge=0)
    yoy_change_pct: Optional[float] = None
    chronic_share: Optional[float] = Field(default=None, ge=0, le=1)
    telehealth_share: Optional[float] = Field(default=None, ge=0, le=1)


class PredictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    series: list[SeriesFeatures] = Field(min_length=1, max_length=MAX_ROWS)


def reload_mark():
    try:
        return os.stat(RELOAD_MARK).st_mtime
    except FileNotFoundError:
        return 0.0


class Served:
    """The models in memory. A reload builds the new pair first and then swaps it in one step."""

    def __init__(self):
        self.lock = threading.Lock()
        self.reload_lock = threading.Lock()
        self.mark = 0.0
        self.load()

    def load(self):
        mark = reload_mark()
        client = MlflowClient()
        found = {}
        for name in (models.FORECASTER, models.CLASSIFIER):
            for alias in (ALIAS, models.ALIAS):            # fall back to @baseline if Lab 9 hasn't run
                try:
                    found[name] = (alias, client.get_model_version_by_alias(name, alias).version)
                    break
                except Exception:
                    continue
            if name not in found:
                raise RuntimeError(f"{name} has no @{ALIAS} or @{models.ALIAS} version in the registry")
        if found == getattr(self, "versions", None):          # same versions as now: nothing to load
            with self.lock:
                self.mark = mark
            return
        loaded = {n: mlflow.pyfunc.load_model(f"models:/{n}/{v}") for n, (_, v) in found.items()}
        with self.lock:
            self.models, self.versions = loaded, found
            self.loaded_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            self.mark = mark

    def refresh(self):
        """Reload if another worker has reloaded since this one last did (the marker is newer than our copy)."""
        if reload_mark() > self.mark:
            with self.reload_lock:
                if reload_mark() > self.mark:
                    self.load()

    def info(self):
        return {n.split("-")[1]: {"version": int(v), "alias": a} for n, (a, v) in self.versions.items()}


app = FastAPI(title="HealthRiskAI prediction API", version="1.0",
              description="Next-month visit forecasts and high-growth probabilities for IQVIA product and payer-group "
                          "series. Aggregate data only: no patient identifiers are accepted or returned.")
served = Served()
STARTED = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
os.makedirs(os.path.dirname(AUDIT_LOG), exist_ok=True)
audit_queue = queue.SimpleQueue()


def audit_writer():
    """Each worker appends its audit lines to a log on the container's own disk, in the background, so a request never
    waits for a disk. Appends there are safe even with several workers writing at once."""
    fd = os.open(LOCAL_AUDIT, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    while True:
        os.write(fd, audit_queue.get().encode("utf-8"))


def audit_copier():
    """One worker at a time (whichever holds the lock) copies new lines into data/serving/requests.jsonl.

    Only one process ever writes that file: a folder shared from Windows into Docker can lose lines, or leave gaps of
    empty bytes, when several processes append to the same file."""
    lock = open(os.path.join(RUN_DIR, "healthriskai-api-audit.lock"), "w")
    fcntl.flock(lock, fcntl.LOCK_EX)                      # waits here unless this worker is the copier
    offset_file = os.path.join(RUN_DIR, "healthriskai-api-audit.offset")
    try:
        with open(offset_file) as f:
            offset = int(f.read() or 0)
    except (FileNotFoundError, ValueError):
        offset = 0
    with open(AUDIT_LOG, "ab") as out:
        while True:
            time.sleep(0.2)
            try:
                size = os.path.getsize(LOCAL_AUDIT)
            except FileNotFoundError:
                continue
            if size < offset:                             # the local log was recreated: start again from its top
                offset = 0
            if size == offset:
                continue
            with open(LOCAL_AUDIT, "rb") as f:
                f.seek(offset)
                chunk = f.read(size - offset)
            cut = chunk.rfind(b"\n") + 1                  # copy whole lines only
            if cut:
                out.write(chunk[:cut])
                out.flush()
                offset += cut
                with open(offset_file + ".tmp", "w") as f:
                    f.write(str(offset))
                os.replace(offset_file + ".tmp", offset_file)


threading.Thread(target=audit_writer, name="audit-writer", daemon=True).start()
threading.Thread(target=audit_copier, name="audit-copier", daemon=True).start()


api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)   # adds the Authorize button to /docs


def require_key(x_api_key: Optional[str] = Depends(api_key_header)):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="missing or wrong X-API-Key header")


@app.middleware("http")
async def audit(request: Request, call_next):
    """Time every request and write one audit line for it, whatever the outcome."""
    start = time.perf_counter()
    request.state.request_id = uuid.uuid4().hex[:12]
    request.state.rows = 0
    response = await call_next(request)
    ms = (time.perf_counter() - start) * 1000
    if request.url.path not in ("/health", "/docs", "/openapi.json"):
        entry = {"time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "request_id": request.state.request_id,
                 "method": request.method, "path": request.url.path, "status": response.status_code,
                 "rows": request.state.rows, "models": served.info(), "latency_ms": round(ms, 2)}
        audit_queue.put(json.dumps(entry) + "\n")
    response.headers["X-Request-ID"] = request.state.request_id
    return response


@app.get("/health")
def health():
    served.refresh()
    return {"status": "ok", "models": served.info(), "loaded_at": served.loaded_at}


@app.get("/model", dependencies=[Depends(require_key)])
def model():
    served.refresh()
    client = MlflowClient()
    registry = {}
    for name in (models.FORECASTER, models.CLASSIFIER):
        try:
            registry[name.split("-")[1]] = int(client.get_model_version_by_alias(name, ALIAS).version)
        except Exception:
            registry[name.split("-")[1]] = None
    return {"serving": served.info(), "registry_champion": registry, "loaded_at": served.loaded_at}


@app.post("/predict", dependencies=[Depends(require_key)])
def predict(body: PredictRequest, request: Request):
    rows = [s.model_dump() for s in body.series]
    request.state.rows = len(rows)
    served.refresh()
    df = pd.DataFrame(rows)
    df[contract.FEATURES] = df[contract.FEATURES].astype(float)
    with served.lock:
        forecaster = served.models[models.FORECASTER]
        classifier = served.models[models.CLASSIFIER]
        info = served.info()
    forecast = models.score(forecaster, df)
    small = (df["visits_avg_3"] < contract.SMALL_COUNT).to_numpy()
    prob = np.full(len(df), np.nan)
    if (~small).any():
        prob[~small] = models.score(classifier, df.loc[~small])
    results = [{"product": r["product"], "payer_group": r["payer_group"],
                "forecast_visits": round(float(f), 1),
                "growth_probability": None if s else round(float(p), 4),
                "high_growth": None if s else bool(p >= 0.5),
                "small_cell": bool(s)} for r, f, p, s in zip(rows, forecast, prob, small)]
    return {"request_id": request.state.request_id, "models": info, "predictions": results}


@app.post("/admin/reload", dependencies=[Depends(require_key)])
def reload():
    before = served.info()
    served.load()
    with open(RELOAD_MARK, "w") as f:                      # tell the other workers to reload on their next request
        f.write(served.loaded_at)
    served.mark = reload_mark()
    return {"before": before, "after": served.info(), "loaded_at": served.loaded_at}


@app.get("/stats", dependencies=[Depends(require_key)])
def stats():
    """Counted from the audit log, so it covers every worker: the requests since this worker started (at most the
    latest 5,000 for the latency figures)."""
    entries = deque(maxlen=5000)
    total = errors = 0
    with open(LOCAL_AUDIT, encoding="utf-8") as f:
        for line in f:
            try:
                e = json.loads(line)
            except ValueError:
                continue
            if e.get("time", "") >= STARTED:
                total += 1
                errors += e.get("status", 200) >= 400
                entries.append(e.get("latency_ms", 0.0))
    lat = np.array(entries) if entries else np.array([0.0])
    return {"requests": total, "errors": errors,
            "latency_ms": {"p50": round(float(np.percentile(lat, 50)), 1),
                           "p95": round(float(np.percentile(lat, 95)), 1),
                           "max": round(float(lat.max()), 1)}}
