"""Orchestration: ingest -> store -> bucketize -> detect -> persist anomalies -> alert."""
from __future__ import annotations

import logging
import threading
import time
from typing import Iterable, Optional

import numpy as np
import pandas as pd

from . import alerts
from .config import Settings
from .db import connect
from .detector import bucketize, explain, score_buckets
from .ingest import ingest_items

log = logging.getLogger("observer")


def ingest_lines(lines: Iterable[str], s: Settings, default_service: str = "unknown") -> dict:
    """In-process ingestion of raw lines (used by /simulate and scripts). Same validation and
    dedup as the HTTP path, but no per-request size limits."""
    items = [line for line in lines if line and line.strip()]
    return ingest_items(items, "lines", default_service, s).to_dict()


_detect_lock = threading.Lock()
_detect_rerun = threading.Event()


def run_detection_guarded(s: Settings) -> dict:
    """Run detection, but never two at once. If a run is already in progress, flag a re-run
    and return immediately: the running thread loops once more so the new data is covered.
    Errors are logged, never raised, because this runs in the background after the response."""
    result: dict = {"status": "coalesced"}
    while True:
        if not _detect_lock.acquire(blocking=False):
            _detect_rerun.set()
            return result
        try:
            _detect_rerun.clear()
            result = run_detection(s)
        except Exception:  # noqa: BLE001 - background job must not die silently
            log.exception("detection run failed")
            result = {"status": "error"}
        finally:
            _detect_lock.release()
        if not _detect_rerun.is_set():
            return result


def load_logs(s: Settings, lookback_seconds: Optional[float] = None,
              service: Optional[str] = None) -> pd.DataFrame:
    """Load the columns detection needs. Lookback is relative to the newest log, not wall clock,
    so replayed historical files work the same as live data."""
    with connect(s.db_path) as conn:
        max_ts = conn.execute("SELECT MAX(ts) FROM logs").fetchone()[0]
        if max_ts is None:
            return pd.DataFrame(columns=["ts", "service", "is_error", "latency_ms"])
        q = "SELECT ts, service, is_error, latency_ms FROM logs WHERE 1=1"
        params: list = []
        if lookback_seconds:
            q += " AND ts >= ?"
            params.append(max_ts - lookback_seconds)
        if service:
            q += " AND service = ?"
            params.append(service)
        df = pd.read_sql_query(q, conn, params=params)
    df["latency_ms"] = pd.to_numeric(df["latency_ms"], errors="coerce")
    return df


def scored_buckets(s: Settings, lookback_seconds: Optional[float] = 24 * 3600,
                   service: Optional[str] = None) -> pd.DataFrame:
    return score_buckets(bucketize(load_logs(s, lookback_seconds, service), s.bucket_seconds), s)


def _top_errors(conn, service: str, start: float, end: float) -> list[tuple[str, int]]:
    rows = conn.execute(
        "SELECT message, COUNT(*) c FROM logs WHERE service=? AND ts>=? AND ts<? AND is_error=1 "
        "GROUP BY message ORDER BY c DESC LIMIT 3", (service, start, end)).fetchall()
    return [(r["message"] or "", r["c"]) for r in rows]


def _clean(v):
    if v is None:
        return None
    if isinstance(v, (np.floating, float)):
        return None if np.isnan(v) else float(v)
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, np.bool_):
        return bool(v)
    return v


def run_detection(s: Settings, now: Optional[float] = None,
                  lookback_seconds: Optional[float] = 24 * 3600) -> dict:
    """Score all buckets, persist new anomalies and fire alerts for them.

    The bucket that is still filling up (its end is in the future) is skipped, otherwise a live
    stream would see half-empty minutes and alert on them.
    """
    now = time.time() if now is None else now
    scored = scored_buckets(s, lookback_seconds)
    if scored.empty:
        return {"buckets_scored": 0, "anomalies_found": 0, "new_anomalies": [], "alerts": []}
    flagged = scored[(scored["is_anomaly"]) & (scored["bucket_start"] + s.bucket_seconds <= now)]

    new_anoms, sent = [], []
    with connect(s.db_path) as conn:
        for row in flagged.sort_values("bucket_start").to_dict("records"):
            row = {k: _clean(v) for k, v in row.items()}
            tops = _top_errors(conn, row["service"], row["bucket_start"], row["bucket_start"] + s.bucket_seconds)
            row["explanation"] = explain(row, tops)
            cur = conn.execute(
                "INSERT OR IGNORE INTO anomalies(service, bucket_start, requests, errors, error_rate, "
                "p95_latency_ms, error_z, latency_z, p_value, iforest_score, reasons, severity, explanation, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (row["service"], row["bucket_start"], row["requests"], row["errors"], row["error_rate"],
                 row["p95_latency_ms"], row["error_z"], row["latency_z"], row["p_value"], row["iforest_score"],
                 row["reasons"], row["severity"], row["explanation"], time.time()))
            if cur.rowcount == 0:
                continue  # already known; never double-alert
            row["id"] = cur.lastrowid
            new_anoms.append(row)
            sent.append(alerts.dispatch(conn, row, s))
    return {
        "buckets_scored": int(len(scored)),
        "anomalies_found": int(len(flagged)),
        "new_anomalies": [{k: row[k] for k in ("id", "service", "bucket_start", "severity", "reasons",
                                                "error_rate", "p95_latency_ms", "explanation")}
                          for row in new_anoms],
        "alerts": [{k: a[k] for k in ("alert_id", "status", "http_status", "attempts", "error")}
                   for a in sent],
    }
