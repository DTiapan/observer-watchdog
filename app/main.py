"""Observer: Intelligent Observability & Event Watchdog. FastAPI entrypoint.

Run:  uvicorn app.main:app --reload     then open http://localhost:8000
"""
from __future__ import annotations

import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import alerts as alerts_mod
from .config import get_settings
from .db import connect, init_db, reset
from .pipeline import ingest_lines, run_detection, scored_buckets
from .simulator import default_incidents, generate

STATIC = Path(__file__).parent / "static"
MAX_LINES_PER_REQUEST = 200_000


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db(get_settings().db_path)
    yield


app = FastAPI(
    title="Observer – Intelligent Observability & Event Watchdog",
    version="1.0.0",
    description="Ingests logs, detects error/latency anomalies (rolling z-score + binomial test + "
                "IsolationForest), fires signed webhook alerts and serves a health dashboard.",
    lifespan=lifespan,
)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


class IngestBody(BaseModel):
    lines: list[str] = Field(..., description="Raw log lines (JSON, plain text or nginx/apache format)")
    default_service: str = Field("unknown", description="Service name for lines that don't carry one")


class SimulateBody(BaseModel):
    minutes: int = Field(180, ge=10, le=24 * 60)
    incidents: bool = True
    seed: Optional[int] = 7
    reset: bool = True


def _rows(conn, sql: str, params=()) -> list[dict]:
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


# ---------------------------------------------------------------- ingest & detect
@app.post("/ingest", tags=["ingest"])
async def ingest(request: Request, detect: bool = True, default_service: str = "unknown"):
    """Ingest logs. Send either JSON `{"lines": [...], "default_service": "..."}` or a raw
    `text/plain` body with one log line per line. Detection runs afterwards unless `detect=false`."""
    s = get_settings()
    ctype = request.headers.get("content-type", "")
    if ctype.startswith("application/json"):
        try:
            body = IngestBody(**json.loads(await request.body()))
        except Exception as exc:  # pydantic or JSON error -> 422
            raise HTTPException(422, f"invalid body: {exc}") from exc
        lines, svc = body.lines, body.default_service
    else:
        lines, svc = (await request.body()).decode("utf-8", errors="replace").splitlines(), default_service
    if len(lines) > MAX_LINES_PER_REQUEST:
        raise HTTPException(413, f"max {MAX_LINES_PER_REQUEST} lines per request")
    result = ingest_lines(lines, s, svc)
    if detect and result["accepted"]:
        result["detection"] = run_detection(s)
    return result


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
    return {"ok": True}


# ---------------------------------------------------------------- read APIs
@app.get("/health", tags=["meta"])
def health():
    s = get_settings()
    with connect(s.db_path) as conn:
        n = conn.execute("SELECT COUNT(*) FROM logs").fetchone()[0]
    return {"status": "ok", "logs": n, "webhook_target": s.webhook_url or alerts_mod.INTERNAL_TARGET}


@app.get("/services", tags=["metrics"])
def services(window_minutes: int = Query(15, ge=1, le=1440)):
    """Current health per service, computed over the last `window_minutes` of log time."""
    s = get_settings()
    df = scored_buckets(s)
    if df.empty:
        return []
    cutoff = df["bucket_start"].max() - window_minutes * 60
    out = []
    with connect(s.db_path) as conn:
        for svc, part in df.groupby("service"):
            recent = part[part["bucket_start"] > cutoff]
            req, err = int(recent["requests"].sum()), int(recent["errors"].sum())
            open_anoms = conn.execute(
                "SELECT COUNT(*), MAX(CASE severity WHEN 'critical' THEN 2 ELSE 1 END) FROM anomalies "
                "WHERE service=? AND bucket_start > ?", (svc, cutoff)).fetchone()
            health = recent["health"].dropna()
            sev = {2: "critical", 1: "warning"}.get(open_anoms[1] or 0, "healthy")
            out.append({
                "service": svc, "requests": req, "errors": err,
                "error_rate": err / req if req else 0.0,
                "p95_latency_ms": None if recent["p95_latency_ms"].dropna().empty
                else float(recent["p95_latency_ms"].dropna().iloc[-1]),
                "health": round(float(health.mean()), 1) if not health.empty else None,
                "anomalies": int(open_anoms[0]), "status": sev,
            })
    return sorted(out, key=lambda r: r["service"])


@app.get("/metrics/timeseries", tags=["metrics"])
def timeseries(service: Optional[str] = None, minutes: int = Query(180, ge=5, le=1440)):
    """Per-bucket metrics and detector output for charts.

    Scoring always uses the same 24h lookback as /detect, then trims to the requested range, so
    the chart's anomaly markers match what the detector alerted on."""
    s = get_settings()
    df = scored_buckets(s, service=service)
    if df.empty:
        return {"buckets": []}
    df = df[df["bucket_start"] > df["bucket_start"].max() - minutes * 60]
    keep = ["service", "bucket_start", "requests", "errors", "error_rate", "p95_latency_ms", "error_z",
            "latency_z", "p_value", "baseline_error_rate", "baseline_p95_ms", "iforest_score",
            "is_anomaly", "reasons", "severity", "health"]
    df = df[keep].astype(object).where(df[keep].notna(), None)
    return {"bucket_seconds": s.bucket_seconds, "buckets": df.to_dict("records")}


@app.get("/anomalies", tags=["metrics"])
def anomalies(service: Optional[str] = None, limit: int = Query(100, le=1000)):
    with connect(get_settings().db_path) as conn:
        if service:
            return _rows(conn, "SELECT * FROM anomalies WHERE service=? ORDER BY bucket_start DESC LIMIT ?",
                         (service, limit))
        return _rows(conn, "SELECT * FROM anomalies ORDER BY bucket_start DESC LIMIT ?", (limit,))


@app.get("/alerts", tags=["alerts"])
def list_alerts(include_suppressed: bool = False, limit: int = Query(100, le=1000)):
    q = "SELECT id, anomaly_id, service, severity, bucket_start, target, status, http_status, attempts, " \
        "error, created_at, payload FROM alerts"
    if not include_suppressed:
        q += " WHERE status != 'suppressed'"
    q += " ORDER BY bucket_start DESC LIMIT ?"
    with connect(get_settings().db_path) as conn:
        rows = _rows(conn, q, (limit,))
    for r in rows:
        r["payload"] = json.loads(r["payload"])
    return rows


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
