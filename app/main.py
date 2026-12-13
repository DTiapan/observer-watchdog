"""Observer: Intelligent Observability & Event Watchdog. FastAPI entrypoint.

Run:  uvicorn app.main:app --reload     then open http://localhost:8000
"""
from __future__ import annotations

import json
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, Optional

import pandas as pd
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import ai as ai_mod
from . import alerts as alerts_mod
from .config import get_settings
from .db import connect, init_db, reset
from .ingest import IngestError, decode_body, ingest_items
from . import rollups
from .pipeline import ingest_lines, run_detection, run_detection_guarded
from .simulator import default_incidents, generate

STATIC = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(_: FastAPI):
    s = get_settings()
    init_db(s.db_path)
    stop = threading.Event()
    worker = threading.Thread(target=alerts_mod.worker_loop, name="alert-delivery", daemon=True,
                              args=(get_settings, stop, s.delivery_interval_seconds))
    worker.start()
    yield
    stop.set()
    alerts_mod.wakeup.set()
    worker.join(timeout=5)


app = FastAPI(
    title="Observer – Intelligent Observability & Event Watchdog",
    version="1.0.0",
    description="Ingests logs, detects error/latency anomalies (rolling z-score + binomial test + "
                "IsolationForest), fires signed webhook alerts and serves a health dashboard.",
    lifespan=lifespan,
)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


class SimulateBody(BaseModel):
    minutes: int = Field(180, ge=10, le=24 * 60)
    incidents: bool = True
    seed: Optional[int] = 7
    reset: bool = True


def _rows(conn, sql: str, params=()) -> list[dict]:
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


# ---------------------------------------------------------------- ingest & detect
@app.post("/ingest", tags=["ingest"], responses={
    400: {"description": "Empty, non-UTF-8 or malformed JSON body"},
    413: {"description": "Body or event count over the limit"},
    415: {"description": "Unsupported Content-Type"},
    422: {"description": "Wrong shape, empty list, or every event rejected"},
    503: {"description": "Storage unavailable; safe to retry (ingest is idempotent)"}})
async def ingest(request: Request, background: BackgroundTasks,
                 detect: Literal["async", "sync", "off"] = "async", default_service: str = "unknown"):
    """Ingest log events.

    * `application/json`: `{"events": [{"timestamp": "...", "service": "...", "level": "...",
      "status": 500, "latency_ms": 12.3, "message": "...", "event_id": "..."}], "default_service": "..."}`
      or `{"lines": ["raw log line", ...]}`
    * `application/x-ndjson` / `text/plain`: one log line per line.

    Partial success: valid events are stored, invalid ones are listed in `errors`. Duplicates are
    skipped, so retrying a request is safe. Detection runs after the response (`detect=async`),
    inline (`sync`) or not at all (`off`)."""
    s = get_settings()
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > s.max_body_bytes:
        return JSONResponse({"detail": f"body exceeds {s.max_body_bytes} bytes"}, status_code=413)
    body = bytearray()
    async for chunk in request.stream():  # enforce the limit even when Content-Length lies or is absent
        body += chunk
        if len(body) > s.max_body_bytes:
            return JSONResponse({"detail": f"body exceeds {s.max_body_bytes} bytes"}, status_code=413)

    def _work():
        items, svc, kind = decode_body(bytes(body), request.headers.get("content-type", ""), s, default_service)
        return ingest_items(items, kind, svc, s)

    try:
        result = await run_in_threadpool(_work)  # parsing + SQLite never block the event loop
    except IngestError as exc:
        headers = {"Retry-After": "5"} if exc.status_code == 503 else None
        return JSONResponse({"detail": exc.message}, status_code=exc.status_code, headers=headers)

    out = result.to_dict()
    if result.accepted == 0 and result.duplicates == 0:
        out["detection"] = "skipped"
        return JSONResponse(out, status_code=422)  # nothing usable: make the client error loud
    if result.accepted == 0 or detect == "off":
        out["detection"] = "skipped"
    elif detect == "sync":
        out["detection"] = await run_in_threadpool(run_detection_guarded, s)
    else:
        background.add_task(run_detection_guarded, s)
        out["detection"] = "scheduled"
    return out


@app.post("/detect", tags=["detect"])
def detect():
    """Run anomaly detection over the last 24h of log time and alert on new anomalies."""
    return run_detection(get_settings())


@app.post("/simulate", tags=["demo"])
def simulate(body: SimulateBody = SimulateBody()):
    """Generate synthetic logs (with optional injected incidents) ending now, ingest and detect."""
    s = get_settings()
    if body.reset:
        reset(s.db_path)
    end = time.time()
    incidents = default_incidents(body.minutes) if body.incidents else []
    lines = generate(end - body.minutes * 60, end, incidents, seed=body.seed)
    result = ingest_lines(lines, s, "api-gateway")
    result["incidents"] = [i.__dict__ for i in incidents]
    result["detection"] = run_detection(s)
    return result


@app.post("/admin/reset", tags=["demo"])
def admin_reset():
    reset(get_settings().db_path)
    ai_mod.reset_state()
    return {"ok": True}


# ---------------------------------------------------------------- read APIs
@app.get("/health", tags=["meta"])
def health():
    s = get_settings()
    with connect(s.db_path) as conn:
        n = conn.execute("SELECT COUNT(*) FROM logs").fetchone()[0]
    return {"status": "ok", "logs": n, "webhook_target": s.webhook_url or alerts_mod.INTERNAL_TARGET}


@app.get("/ai/status", tags=["ai"])
def ai_status():
    """AI layer state: active | disabled (no OPENROUTER_API_KEY) | circuit_open | budget_exceeded,
    plus 24h call count, cost and the last run (with its error, if it failed)."""
    return ai_mod.status(get_settings())


@app.get("/ai/runs", tags=["ai"])
def ai_runs(limit: int = Query(20, le=200)):
    """Recent AI analyses: model, latency, tokens, cost and the validated verdicts."""
    with connect(get_settings().db_path) as conn:
        rows = _rows(conn, "SELECT * FROM ai_runs ORDER BY minute DESC LIMIT ?", (limit,))
    for r in rows:
        r["verdict"] = json.loads(r["verdict"]) if r["verdict"] else None
    return rows


def _anomaly_index(conn, start: float, service: Optional[str] = None) -> dict:
    q = "SELECT service, bucket_start, severity, reasons, source FROM anomalies WHERE bucket_start >= ?"
    params: list = [start]
    if service:
        q += " AND service = ?"
        params.append(service)
    return {(r["service"], r["bucket_start"]): dict(r) for r in conn.execute(q, params)}


def _health(requests: int, error_rate: float, p95: Optional[float], base_p95: Optional[float],
            anomaly: Optional[dict]) -> Optional[float]:
    if requests == 0:
        return 0.0 if anomaly and "traffic_drop" in (anomaly.get("reasons") or "") else None
    lat_pen = 0.0
    if p95 and base_p95:
        lat_pen = min(30.0, max(0.0, (p95 / base_p95 - 1.0) * 15.0))
    h = max(0.0, 100.0 - min(70.0, error_rate * 200.0) - lat_pen)
    if anomaly and "traffic_drop" in (anomaly.get("reasons") or ""):
        h = min(h, 40.0)
    return round(h, 1)


def _read_window(minutes: int, service: Optional[str] = None):
    """RED buckets from rollups joined with STORED anomalies: reads never re-run detection."""
    s = get_settings()
    with connect(s.db_path) as conn:
        df = rollups.load(conn, s.bucket_seconds, minutes * 60, service)
        # Hide the minute that is still filling up: a half-counted minute looks like a traffic drop.
        df = df[df["bucket_start"] + s.bucket_seconds <= time.time()]
        anoms = _anomaly_index(conn, float(df["bucket_start"].min()) if not df.empty else 0.0, service)
    return s, df, anoms


@app.get("/services", tags=["metrics"])
def services(window_minutes: int = Query(15, ge=1, le=1440)):
    """Current RED health per service over the last `window_minutes` (rollups + stored anomalies)."""
    s, df, anoms = _read_window(max(window_minutes, 60))
    if df.empty:
        return []
    cutoff = df["bucket_start"].max() - window_minutes * 60
    out = []
    for svc, part in df.groupby("service"):
        base_p95 = part["p95_latency_ms"].median()
        recent = part[part["bucket_start"] > cutoff]
        req, err = int(recent["requests"].sum()), int(recent["errors"].sum())
        found = [anoms[(svc, b)] for b in recent["bucket_start"] if (svc, b) in anoms]
        sev = "critical" if any(a["severity"] == "critical" for a in found) else \
            "warning" if found else "healthy"
        healths = [h for h in (_health(int(r.requests), float(r.error_rate),
                                       None if pd.isna(r.p95_latency_ms) else float(r.p95_latency_ms),
                                       None if pd.isna(base_p95) else float(base_p95),
                                       anoms.get((svc, r.bucket_start)))
                               for r in recent.itertuples()) if h is not None]
        lat = recent["p95_latency_ms"].dropna()
        out.append({
            "service": svc, "requests": req, "errors": err,
            "rate_per_min": round(req / max(1, len(recent)), 1),
            "error_rate": err / req if req else 0.0,
            "p95_latency_ms": None if lat.empty else float(lat.iloc[-1]),
            "health": round(sum(healths) / len(healths), 1) if healths else None,
            "anomalies": len(found), "status": sev,
        })
    return sorted(out, key=lambda r: r["service"])


@app.get("/metrics/timeseries", tags=["metrics"])
def timeseries(service: Optional[str] = None, minutes: int = Query(180, ge=5, le=1440)):
    """Per-minute RED metrics (Rate, Errors, Duration) with stored anomaly markers."""
    s, df, anoms = _read_window(minutes, service)
    if df.empty:
        return {"bucket_seconds": s.bucket_seconds, "buckets": []}
    base = df.groupby("service")["p95_latency_ms"].median().to_dict()
    out = []
    for r in df.itertuples():
        a = anoms.get((r.service, r.bucket_start))
        p95 = None if pd.isna(r.p95_latency_ms) else float(r.p95_latency_ms)
        b = base.get(r.service)
        out.append({
            "service": r.service, "bucket_start": float(r.bucket_start), "requests": int(r.requests),
            "errors": int(r.errors), "error_rate": float(r.error_rate), "p95_latency_ms": p95,
            "is_anomaly": a is not None, "severity": a["severity"] if a else None,
            "reasons": a["reasons"] if a else "", "source": a["source"] if a else None,
            "health": _health(int(r.requests), float(r.error_rate), p95,
                              None if b is None or pd.isna(b) else float(b), a),
        })
    return {"bucket_seconds": s.bucket_seconds, "buckets": out}


@app.get("/anomalies", tags=["metrics"])
def anomalies(service: Optional[str] = None, limit: int = Query(100, le=1000)):
    with connect(get_settings().db_path) as conn:
        if service:
            return _rows(conn, "SELECT * FROM anomalies WHERE service=? ORDER BY bucket_start DESC LIMIT ?",
                         (service, limit))
        return _rows(conn, "SELECT * FROM anomalies ORDER BY bucket_start DESC LIMIT ?", (limit,))


@app.get("/alerts", tags=["alerts"])
def list_alerts(include_suppressed: bool = False, status: Optional[str] = None,
                limit: int = Query(100, le=1000)):
    """Alert outbox: pending (with next retry time), delivered, dead (gave up), suppressed (cooldown)."""
    q = ("SELECT id, alert_uid, anomaly_id, service, severity, bucket_start, target, status, http_status, "
         "attempts, error, next_attempt_at, last_attempt_at, delivered_at, created_at, payload FROM alerts WHERE 1=1")
    params: list = []
    if status:
        q += " AND status = ?"
        params.append(status)
    elif not include_suppressed:
        q += " AND status != 'suppressed'"
    q += " ORDER BY bucket_start DESC LIMIT ?"
    params.append(limit)
    s = get_settings()
    with connect(s.db_path) as conn:
        rows = _rows(conn, q, params)
    for r in rows:
        r["payload"] = json.loads(r["payload"])
        r["max_attempts"] = 1 + s.webhook_max_retries
    return rows


@app.post("/alerts/{alert_id}/retry", tags=["alerts"])
def retry_alert(alert_id: int):
    """Replay a dead alert (fresh budget: 1 attempt + max retries)."""
    if not alerts_mod.requeue(get_settings(), alert_id):
        raise HTTPException(409, "only dead alerts can be replayed")
    return {"requeued": alert_id}


# ---------------------------------------------------------------- webhook sink (the "receiver")
@app.post("/webhook/sink", tags=["alerts"])
async def webhook_sink(request: Request):
    """A stand-in for Slack/PagerDuty. Verifies the HMAC signature and stores the payload.
    Point WEBHOOK_URL at this endpoint to exercise a real HTTP round trip."""
    s = get_settings()
    body = await request.body()
    ok = alerts_mod.verify(body, request.headers.get("x-observer-signature"), s.webhook_secret)
    if not ok:
        raise HTTPException(401, "bad signature")
    with connect(s.db_path) as conn:
        conn.execute("INSERT INTO webhook_inbox(received_at, signature_ok, payload) VALUES (?,?,?)",
                     (time.time(), 1, body.decode()))
    return {"received": True}


@app.get("/webhook/inbox", tags=["alerts"])
def webhook_inbox(limit: int = Query(50, le=500)):
    with connect(get_settings().db_path) as conn:
        rows = _rows(conn, "SELECT * FROM webhook_inbox ORDER BY id DESC LIMIT ?", (limit,))
    for r in rows:
        r["payload"] = json.loads(r["payload"])
    return rows


# ---------------------------------------------------------------- dashboard
@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(STATIC / "dashboard.html")
