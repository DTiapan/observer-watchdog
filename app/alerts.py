"""Alert management: cooldown/escalation, a transactional outbox and a retrying delivery worker.

Lifecycle of an alert row:  pending -> delivered
                                    -> pending (retry scheduled, up to 3 retries) -> ... -> dead
                            suppressed (cooldown; never sent)
Delivery is at-least-once: receivers should dedupe on the X-Observer-Alert-Id header."""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import logging
import threading
import time
import uuid
from datetime import datetime, timezone

import httpx

from .config import Settings
from .db import connect

log = logging.getLogger("observer")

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
        "source": anomaly.get("source", "rules"),
        "ai": _ai_block(anomaly.get("ai")),
    }


def _ai_block(ai) -> dict | None:
    """The AI analyst's opinion, if it gave one. Kept separate from the rule metrics on purpose:
    receivers can route on the numbers and show the narrative to humans."""
    if not ai:
        return None
    if isinstance(ai, str):
        ai = json.loads(ai)
    return {k: ai.get(k) for k in ("model", "anomalous", "severity", "confidence", "category",
                                   "probable_cause", "correlated_services")}


ACTIVE = ("pending", "delivered")  # alerts that count for cooldown; a dead alert doesn't


def _in_cooldown(conn: sqlite3.Connection, service: str, bucket_start: float, s: Settings) -> bool:
    """True if this service already has an alert (pending or delivered) within the cooldown window,
    measured in log time so replayed files behave like live traffic.

    Dead alerts do NOT count: if a page could not be delivered, the next anomalous minute of the
    same incident is allowed to try again with a fresh alert."""
    row = conn.execute(
        f"SELECT 1 FROM alerts WHERE service=? AND status IN {ACTIVE} AND ABS(bucket_start - ?) < ? LIMIT 1",
        (service, bucket_start, s.alert_cooldown_seconds),
    ).fetchone()
    return row is not None


def _escalation(conn: sqlite3.Connection, service: str, bucket_start: float, severity: str,
                s: Settings) -> bool:
    """A critical anomaly breaks through a cooldown that only covered warnings."""
    if severity != "critical":
        return False
    row = conn.execute(
        f"SELECT 1 FROM alerts WHERE service=? AND status IN {ACTIVE} AND severity='critical' "
        "AND ABS(bucket_start - ?) < ? LIMIT 1",
        (service, bucket_start, s.alert_cooldown_seconds),
    ).fetchone()
    return row is None


def dispatch(conn: sqlite3.Connection, anomaly: dict, s: Settings, mute_reason: str | None = None) -> dict:
    """Decide whether an anomaly should alert and, if so, enqueue it in the outbox.

    No network I/O happens here. The alert row is written in the caller's transaction, i.e. the
    same transaction that stores the anomaly: either both exist or neither does, so a crash can
    never leave an anomaly that will silently never page. The delivery worker sends it."""
    payload = build_payload(anomaly, s)
    payload["alert_uid"] = uuid.uuid4().hex
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    target = s.webhook_url or INTERNAL_TARGET
    suppressed = _in_cooldown(conn, anomaly["service"], anomaly["bucket_start"], s) and not _escalation(
        conn, anomaly["service"], anomaly["bucket_start"], anomaly["severity"], s)
    reason = "cooldown" if suppressed else None
    if mute_reason and not suppressed:
        suppressed, reason = True, mute_reason
    now = time.time()
    status = "suppressed" if suppressed else "pending"
    cur = conn.execute(
        "INSERT INTO alerts(anomaly_id, alert_uid, service, severity, bucket_start, target, payload, status, "
        "http_status, attempts, error, next_attempt_at, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (anomaly.get("id"), payload["alert_uid"], anomaly["service"], anomaly["severity"],
         anomaly["bucket_start"], target, body, status, None, 0, reason,
         None if suppressed else now, now),
    )
    return {"alert_id": cur.lastrowid, "status": status, "payload": payload}


# --------------------------------------------------------------------------- delivery worker
_deliver_lock = threading.Lock()
wakeup = threading.Event()


def _retry_delays(s: Settings) -> list[float]:
    delays = [float(x) for x in s.webhook_retry_backoff.split(",") if x.strip()]
    return (delays + delays[-1:] * s.webhook_max_retries)[: s.webhook_max_retries]


def _attempt(body: str, alert_uid: str, attempt: int, s: Settings, conn_path: str) -> tuple[bool, bool, int | None, str | None, float | None]:
    """One delivery attempt. Returns (ok, retryable, http_status, error, retry_after_seconds)."""
    if not s.webhook_url:  # simulated delivery straight into the sink table
        with connect(conn_path) as conn:
            conn.execute("INSERT INTO webhook_inbox(received_at, signature_ok, payload) VALUES (?,?,?)",
                         (time.time(), 1, body))
        return True, False, 200, None, None
    headers = {"Content-Type": "application/json", "User-Agent": "observer-watchdog/1.0",
               "X-Observer-Signature": sign(body.encode(), s.webhook_secret),
               "X-Observer-Alert-Id": alert_uid, "X-Observer-Attempt": str(attempt)}
    try:
        r = httpx.post(s.webhook_url, content=body.encode(), headers=headers, timeout=s.webhook_timeout)
    except httpx.HTTPError as exc:
        return False, True, None, f"{type(exc).__name__}: {exc}", None
    if 200 <= r.status_code < 300:
        return True, False, r.status_code, None, None
    retry_after = None
    ra = r.headers.get("retry-after", "")
    if ra.strip().isdigit():
        retry_after = min(float(ra), 3600.0)
    retryable = r.status_code >= 500 or r.status_code in (408, 429)
    return False, retryable, r.status_code, f"HTTP {r.status_code}", retry_after


def deliver_due(s: Settings, now: float | None = None, limit: int = 50) -> dict:
    """Send every pending alert whose next attempt is due. Safe to call from several threads:
    a lock makes sure one alert is never in flight twice from this process.

    Policy: 1 initial attempt + at most `webhook_max_retries` retries (default 3) with backoff
    (default 30 s, 2 min, 10 min; a receiver's Retry-After wins if longer). Network errors,
    5xx, 408 and 429 are retried; any other 4xx is permanent. Out of retries -> `dead`."""
    stats = {"delivered": 0, "retry_scheduled": 0, "dead": 0}
    with _deliver_lock:
        now = time.time() if now is None else now
        with connect(s.db_path) as conn:   # read, then release the DB before any network I/O
            due = [dict(r) for r in conn.execute(
                "SELECT id, alert_uid, payload, attempts FROM alerts WHERE status='pending' "
                "AND next_attempt_at <= ? ORDER BY next_attempt_at LIMIT ?", (now, limit))]
        delays = _retry_delays(s)
        for a in due:
            attempt = a["attempts"] + 1
            ok, retryable, http_status, error, retry_after = _attempt(a["payload"], a["alert_uid"], attempt, s,
                                                                      s.db_path)
            if ok:
                status, next_at = "delivered", None
            elif retryable and attempt <= s.webhook_max_retries:
                status = "pending"
                next_at = time.time() + max(delays[attempt - 1], retry_after or 0)
            else:
                status, next_at = "dead", None
            stats["retry_scheduled" if status == "pending" else status] += 1
            with connect(s.db_path) as conn:
                conn.execute(
                    "UPDATE alerts SET status=?, http_status=?, attempts=?, error=?, next_attempt_at=?, "
                    "last_attempt_at=?, delivered_at=? WHERE id=? AND status='pending'",
                    (status, http_status, attempt, error, next_at, time.time(),
                     time.time() if ok else None, a["id"]))
    return stats


def requeue(s: Settings, alert_id: int) -> bool:
    """Manual replay of a dead alert: a fresh budget of 1 attempt + max retries."""
    with connect(s.db_path) as conn:
        cur = conn.execute("UPDATE alerts SET status='pending', attempts=0, error=NULL, next_attempt_at=? "
                           "WHERE id=? AND status='dead'", (time.time(), alert_id))
    wakeup.set()
    return cur.rowcount == 1


def worker_loop(get_settings, stop: threading.Event, interval: float = 2.0) -> None:
    """Background delivery loop: wakes every `interval` seconds, or immediately when new alerts
    are enqueued. Exceptions are logged and the loop keeps going."""
    while not stop.is_set():
        try:
            deliver_due(get_settings())
        except Exception:  # noqa: BLE001
            log.exception("alert delivery loop failed")
        wakeup.wait(interval)
        wakeup.clear()
