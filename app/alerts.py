"""Simulated webhook alerting with HMAC signing, retries, cooldown and an audit trail."""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import time
from datetime import datetime, timezone

import httpx

from .config import Settings

INTERNAL_TARGET = "internal://webhook-sink"


def sign(body: bytes, secret: str) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify(body: bytes, signature: str | None, secret: str) -> bool:
    return bool(signature) and hmac.compare_digest(sign(body, secret), signature)


def build_payload(anomaly: dict, s: Settings) -> dict:
    iso = datetime.fromtimestamp(anomaly["bucket_start"], tz=timezone.utc).isoformat()
    return {
        "event": "observer.anomaly.detected",
        "severity": anomaly["severity"],
        "service": anomaly["service"],
        "window_start": iso,
        "window_seconds": s.bucket_seconds,
        "reasons": anomaly["reasons"].split(","),
        "metrics": {
            "requests": int(anomaly["requests"]),
            "errors": int(anomaly["errors"]),
            "error_rate": round(float(anomaly["error_rate"]), 4),
            "p95_latency_ms": None if anomaly.get("p95_latency_ms") is None
            else round(float(anomaly["p95_latency_ms"]), 1),
            "error_z": None if anomaly.get("error_z") is None else round(float(anomaly["error_z"]), 2),
            "latency_z": None if anomaly.get("latency_z") is None else round(float(anomaly["latency_z"]), 2),
            "binomial_p_value": anomaly.get("p_value"),
            "iforest_score": None if anomaly.get("iforest_score") is None
            else round(float(anomaly["iforest_score"]), 3),
        },
        "summary": anomaly.get("explanation") or "",
        "dashboard_url": f"{s.public_url}/?service={anomaly['service']}",
        "anomaly_id": anomaly.get("id"),
    }


def _in_cooldown(conn: sqlite3.Connection, service: str, bucket_start: float, s: Settings) -> bool:
    """True if this service already alerted within the cooldown window (in log time).

    Using log time rather than wall-clock time means replaying historical logs behaves exactly
    like live traffic: one incident spanning several minutes produces one alert, not five.
    A critical anomaly is allowed to break through a cooldown that only covered warnings.
    """
    row = conn.execute(
        "SELECT severity FROM alerts WHERE service=? AND status IN ('delivered','failed') "
        "AND ABS(bucket_start - ?) < ? ORDER BY bucket_start DESC LIMIT 1",
        (service, bucket_start, s.alert_cooldown_seconds),
    ).fetchone()
    return row is not None


def _escalation(conn: sqlite3.Connection, service: str, bucket_start: float, severity: str,
                s: Settings) -> bool:
    if severity != "critical":
        return False
    row = conn.execute(
        "SELECT 1 FROM alerts WHERE service=? AND status IN ('delivered','failed') AND severity='critical' "
        "AND ABS(bucket_start - ?) < ? LIMIT 1",
        (service, bucket_start, s.alert_cooldown_seconds),
    ).fetchone()
    return row is None


def deliver(body: bytes, s: Settings, conn: sqlite3.Connection) -> tuple[str, int | None, int, str | None]:
    """Send the payload. Returns (status, http_status, attempts, error)."""
    signature = sign(body, s.webhook_secret)
    if not s.webhook_url:
        # Simulated delivery: write straight into the sink table, exactly as /webhook/sink would.
        conn.execute("INSERT INTO webhook_inbox(received_at, signature_ok, payload) VALUES (?,?,?)",
                     (time.time(), 1, body.decode()))
        return "delivered", 200, 1, None
    # Release our write lock first: the receiver may be this same app writing to the same SQLite file.
    conn.commit()
    headers = {"Content-Type": "application/json", "X-Observer-Signature": signature,
               "User-Agent": "observer-watchdog/1.0"}
    last_err, last_status = None, None
    for attempt in range(1, s.webhook_retries + 1):
        try:
            r = httpx.post(s.webhook_url, content=body, headers=headers, timeout=s.webhook_timeout)
            last_status = r.status_code
            if 200 <= r.status_code < 300:
                return "delivered", r.status_code, attempt, None
            last_err = f"HTTP {r.status_code}"
            if 400 <= r.status_code < 500 and r.status_code != 429:
                break  # client error: retrying won't help
        except httpx.HTTPError as exc:
            last_err = f"{type(exc).__name__}: {exc}"
        if attempt < s.webhook_retries:
            time.sleep(min(0.5 * 2 ** (attempt - 1), 4))
    return "failed", last_status, attempt, last_err


def dispatch(conn: sqlite3.Connection, anomaly: dict, s: Settings) -> dict:
    """Decide whether to alert on an anomaly, deliver it and record the outcome."""
    payload = build_payload(anomaly, s)
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    target = s.webhook_url or INTERNAL_TARGET
    suppressed = _in_cooldown(conn, anomaly["service"], anomaly["bucket_start"], s) and not _escalation(
        conn, anomaly["service"], anomaly["bucket_start"], anomaly["severity"], s)
    if suppressed:
        status, http_status, attempts, error = "suppressed", None, 0, "cooldown"
    else:
        status, http_status, attempts, error = deliver(body, s, conn)
    cur = conn.execute(
        "INSERT INTO alerts(anomaly_id, service, severity, bucket_start, target, payload, status, "
        "http_status, attempts, error, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (anomaly.get("id"), anomaly["service"], anomaly["severity"], anomaly["bucket_start"], target,
         body.decode(), status, http_status, attempts, error, time.time()),
    )
    return {"alert_id": cur.lastrowid, "status": status, "http_status": http_status,
            "attempts": attempts, "error": error, "payload": payload}
