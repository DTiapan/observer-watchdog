"""Orchestration: rollups -> detect -> persist anomalies -> alert, plus retention."""
from __future__ import annotations

import logging
import threading
import time
from typing import Iterable, Optional

import numpy as np
import pandas as pd

import json

from . import ai, alerts
from .config import Settings
from .db import connect
from . import rollups
from .detector import explain, score_buckets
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
            global _last_purge
            if time.time() - _last_purge > 3600:
                purge_old_data(s)
                _last_purge = time.time()
            result = run_detection(s)
        except Exception:  # noqa: BLE001 - background job must not die silently
            log.exception("detection run failed")
            result = {"status": "error"}
        finally:
            _detect_lock.release()
        if not _detect_rerun.is_set():
            return result


def scored_buckets(s: Settings, lookback_seconds: Optional[float] = None,
                   service: Optional[str] = None) -> pd.DataFrame:
    """Score per-minute RED buckets read from the rollup table (never from raw logs).

    Cost depends on services x minutes in the lookback, not on log volume."""
    lookback = lookback_seconds or s.detect_lookback_minutes * 60
    with connect(s.db_path) as conn:
        buckets = rollups.load(conn, s.bucket_seconds, lookback, service)
    return score_buckets(buckets, s)


_last_purge = 0.0


def purge_old_data(s: Settings, now: Optional[float] = None) -> dict:
    """Retention: raw logs live as long as ingestion accepts them (7 days by default); rollups,
    anomalies and alerts are kept 30 days. Cheap, indexed deletes."""
    now = time.time() if now is None else now
    with connect(s.db_path) as conn:
        logs = conn.execute("DELETE FROM logs WHERE ts < ?", (now - s.max_event_age_seconds,)).rowcount \
            if s.max_event_age_seconds else 0
        cutoff = now - 30 * 86400
        roll = conn.execute("DELETE FROM metrics_minute WHERE minute < ?", (cutoff,)).rowcount
    return {"logs": logs, "rollups": roll}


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


AI_CARRY_SECONDS = 600  # a verdict for an incident's onset minute also covers the next 10 minutes


def _verdict_for(verdicts: dict, service: str, minute: float) -> Optional[dict]:
    best = None
    for (svc, m), v in verdicts.items():
        if svc == service and minute - AI_CARRY_SECONDS <= m <= minute and (best is None or m > best[0]):
            best = (m, v)
    if best is None:
        return None
    return dict(best[1], exact=best[0] == minute)


def decide(closed: pd.DataFrame, flagged: pd.DataFrame, verdicts: dict, s: Settings) -> list[tuple[dict, Optional[str]]]:
    """Combine the rule layer and the AI layer. Returns [(anomaly row, mute_reason or None)].

    hybrid      rules hit + AI agrees            -> source 'both', AI cause in the explanation
                rules hit + AI says noise (>=0.9) -> stored, alert muted (ai_noise); never for critical
                rules miss + AI flags (>=0.7)     -> source 'ai' anomaly + alert (exact minute only)
                AI unavailable                    -> rules only
    ai_first    like hybrid, but while the AI has a verdict a rule hit it calls 'not anomalous' is muted
                (critical rule hits still page: a hard floor the AI can't override)
    rules_first rules decide; the AI only annotates
    """
    mode = s.ai_decision_mode if s.ai_decision_mode in ("hybrid", "ai_first", "rules_first") else "rules_first"
    out: list[tuple[dict, Optional[str]]] = []
    flagged_keys = set()
    for row in flagged.sort_values("bucket_start").to_dict("records"):
        row = {k: _clean(v) for k, v in row.items()}
        flagged_keys.add((row["service"], row["bucket_start"]))
        v = _verdict_for(verdicts, row["service"], row["bucket_start"])
        row["ai"], row["source"], mute = v, "rules", None
        if v:
            if v.get("anomalous"):
                row["source"] = "both"
            elif mode != "rules_first" and row["severity"] != "critical":
                noise = v.get("category") == "noise" and v.get("confidence", 0) >= s.ai_noise_confidence
                if noise or (mode == "ai_first" and v.get("exact")):
                    mute = "ai_noise"
        out.append((row, mute))
    if mode != "rules_first" and verdicts:
        for (svc, m), v in verdicts.items():
            if (svc, m) in flagged_keys or not v.get("anomalous") or v.get("confidence", 0) < s.ai_min_confidence:
                continue
            match = closed[(closed["service"] == svc) & (closed["bucket_start"] == m)]
            if match.empty:
                continue
            row = {k: _clean(x) for k, x in match.iloc[0].to_dict().items()}
            row.update(reasons="ai_detected", severity=v.get("severity") if v.get("severity") in ("warning", "critical")
                       else "warning", source="ai", ai=dict(v, exact=True))
            out.append((row, None))
    out.sort(key=lambda rm: rm[0]["bucket_start"])
    return out


def run_detection(s: Settings, now: Optional[float] = None,
                  lookback_seconds: Optional[float] = None) -> dict:
    """Score all buckets, persist new anomalies and fire alerts for them.

    The bucket that is still filling up (its end is in the future) is skipped, otherwise a live
    stream would see half-empty minutes and alert on them.
    """
    now = time.time() if now is None else now
    scored = scored_buckets(s, lookback_seconds)
    if scored.empty:
        return {"buckets_scored": 0, "anomalies_found": 0, "new_anomalies": [], "alerts": []}
    closed = scored[scored["bucket_start"] + s.bucket_seconds <= now]
    flagged = closed[closed["is_anomaly"]]

    # AI layer: analyse the onset minute of each interesting stretch (bounded, cached per minute).
    ai_results = ai.analyse(scored, ai.choose_minutes(scored, now, s), s)
    verdicts = ai.latest_verdicts(s, since=float(scored["bucket_start"].min())) if s.openrouter_api_key else {}
    decisions = decide(closed, flagged, verdicts, s)

    new_anoms, sent = [], []
    with connect(s.db_path) as conn:
        for row, mute in decisions:
            tops = _top_errors(conn, row["service"], row["bucket_start"], row["bucket_start"] + s.bucket_seconds)
            row["explanation"] = explain(row, tops) if row["reasons"] != "ai_detected" else ""
            v = row.get("ai")
            if v and v.get("anomalous") and v.get("probable_cause"):
                row["explanation"] = (f"AI ({v.get('category')}, confidence {v.get('confidence', 0):.0%}): "
                                      f"{v['probable_cause']}" + (" | Rules: " + row["explanation"] if row["explanation"] else ""))
            cur = conn.execute(
                "INSERT OR IGNORE INTO anomalies(service, bucket_start, requests, errors, error_rate, "
                "p95_latency_ms, error_z, latency_z, p_value, iforest_score, reasons, severity, explanation, "
                "source, ai, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (row["service"], row["bucket_start"], row["requests"], row["errors"], row["error_rate"],
                 row["p95_latency_ms"], row["error_z"], row["latency_z"], row["p_value"], row["iforest_score"],
                 row["reasons"], row["severity"], row["explanation"], row["source"],
                 json.dumps(v) if v else None, time.time()))
            if cur.rowcount == 0:
                continue  # already known; never double-alert
            row["id"] = cur.lastrowid
            new_anoms.append(row)
            sent.append(alerts.dispatch(conn, row, s, mute_reason=mute))
    # Anomalies + their pending alerts are committed together above. Now send what's due; failures
    # are retried later by the background worker, never by sleeping here.
    delivery = alerts.deliver_due(s) if any(a["status"] == "pending" for a in sent) else {}
    if sent:
        with connect(s.db_path) as conn:
            final = {r["id"]: dict(r) for r in conn.execute(
                f"SELECT id, status, http_status, attempts, error FROM alerts WHERE id IN "
                f"({','.join('?' * len(sent))})", [a["alert_id"] for a in sent])}
        for a in sent:
            f = final.get(a["alert_id"], {})
            a.update({"status": f.get("status", a["status"]), "http_status": f.get("http_status"),
                      "attempts": f.get("attempts", 0), "error": f.get("error")})
    return {
        "delivery": delivery,
        "ai": {"enabled": bool(s.openrouter_api_key), "decision_mode": s.ai_decision_mode,
               "minutes_analysed": sorted(ai_results)},
        "buckets_scored": int(len(scored)),
        "anomalies_found": int(len(flagged)),
        "new_anomalies": [{k: row[k] for k in ("id", "service", "bucket_start", "severity", "reasons",
                                                "error_rate", "p95_latency_ms", "explanation", "source")}
                          for row in new_anoms],
        "alerts": [{k: a[k] for k in ("alert_id", "status", "http_status", "attempts", "error")}
                   for a in sent],
    }
