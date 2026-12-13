"""Per-minute RED rollups: the only data detection and the dashboard read.

Each (service, minute) row holds Rate (requests), Errors and a compact latency histogram from
which Duration (p95) is derived. Rollups are updated in the same transaction as the raw insert,
and only for rows that were actually inserted (duplicates never double-count).

Latency histogram: log-scale buckets with ratio 1.1 between edges, from 0.1 ms to 1 hour. A
quantile read from it is within ~5% of the exact value, which is plenty for alerting and keeps
each row small (a sparse {bucket: count} JSON map, typically 10-30 entries).
"""
from __future__ import annotations

import json
import math
import sqlite3
from collections import defaultdict
from typing import Iterable, Optional

import numpy as np
import pandas as pd

from .parser import LogRecord

RATIO = 1.1
MIN_MS = 0.1
_LOG_RATIO = math.log(RATIO)
ROLLUP_COLUMNS = ["service", "bucket_start", "requests", "errors", "error_rate", "p95_latency_ms"]


def bucket_index(latency_ms: float) -> int:
    if latency_ms <= MIN_MS:
        return 0
    return int(math.log(latency_ms / MIN_MS) / _LOG_RATIO) + 1


def bucket_value(idx: int) -> float:
    """Representative value of a bucket: the geometric midpoint of its edges."""
    if idx <= 0:
        return MIN_MS
    lo = MIN_MS * RATIO ** (idx - 1)
    return lo * math.sqrt(RATIO)


def quantile(hist: dict, q: float) -> Optional[float]:
    total = sum(hist.values())
    if total == 0:
        return None
    target = q * total
    cum = 0
    for idx in sorted(hist):
        cum += hist[idx]
        if cum >= target:
            return bucket_value(idx)
    return bucket_value(max(hist))


def _minute(ts: float, bucket_seconds: int) -> float:
    return float(int(ts // bucket_seconds) * bucket_seconds)


def apply(conn: sqlite3.Connection, records: Iterable[LogRecord], bucket_seconds: int = 60) -> int:
    """Fold inserted records into the rollup table. Must run inside the ingest transaction."""
    deltas: dict = defaultdict(lambda: [0, 0, defaultdict(int)])
    for r in records:
        d = deltas[(r.service, _minute(r.ts, bucket_seconds))]
        d[0] += 1
        d[1] += int(r.is_error)
        if r.latency_ms is not None:
            d[2][bucket_index(r.latency_ms)] += 1
    for (service, minute), (req, err, hist) in deltas.items():
        row = conn.execute("SELECT lat_hist FROM metrics_minute WHERE service=? AND minute=?",
                           (service, minute)).fetchone()
        if row is None:
            conn.execute("INSERT INTO metrics_minute(service, minute, requests, errors, lat_hist) "
                         "VALUES (?,?,?,?,?)", (service, minute, req, err,
                                                json.dumps({str(k): v for k, v in hist.items()})))
        else:
            merged = {int(k): v for k, v in json.loads(row["lat_hist"]).items()}
            for k, v in hist.items():
                merged[k] = merged.get(k, 0) + v
            conn.execute("UPDATE metrics_minute SET requests=requests+?, errors=errors+?, lat_hist=? "
                         "WHERE service=? AND minute=?",
                         (req, err, json.dumps({str(k): v for k, v in merged.items()}), service, minute))
    return len(deltas)


def rebuild(conn: sqlite3.Connection, bucket_seconds: int = 60) -> int:
    """Recompute all rollups from raw logs (migration / repair). Streams in chunks."""
    conn.execute("DELETE FROM metrics_minute")
    cur = conn.execute("SELECT ts, service, is_error, latency_ms FROM logs ORDER BY service, ts")
    n = 0
    while True:
        rows = cur.fetchmany(20_000)
        if not rows:
            break
        recs = [LogRecord(r["ts"], r["service"], "", None, r["latency_ms"], "", bool(r["is_error"]), "")
                for r in rows]
        # a fresh cursor is needed for writes while the read cursor is open
        n += apply(conn, recs, bucket_seconds)
    return n


def load(conn: sqlite3.Connection, bucket_seconds: int, lookback_seconds: Optional[float] = None,
         service: Optional[str] = None, end: Optional[float] = None) -> pd.DataFrame:
    """Dense per-service buckets with RED metrics, read from rollups.

    The time range runs up to the newest minute of ANY service, so a service that stops sending
    logs shows up as zero-traffic buckets instead of simply disappearing."""
    latest = conn.execute("SELECT MAX(minute) FROM metrics_minute").fetchone()[0] if end is None else end
    if latest is None:
        return pd.DataFrame(columns=ROLLUP_COLUMNS)
    q = "SELECT service, minute, requests, errors, lat_hist FROM metrics_minute WHERE minute <= ?"
    params: list = [latest]
    if lookback_seconds:
        q += " AND minute > ?"
        params.append(latest - lookback_seconds)
    if service:
        q += " AND service = ?"
        params.append(service)
    rows = conn.execute(q, params).fetchall()
    if not rows:
        return pd.DataFrame(columns=ROLLUP_COLUMNS)
    df = pd.DataFrame({
        "service": [r["service"] for r in rows],
        "bucket_start": [r["minute"] for r in rows],
        "requests": [r["requests"] for r in rows],
        "errors": [r["errors"] for r in rows],
        "p95_latency_ms": [quantile({int(k): v for k, v in json.loads(r["lat_hist"]).items()}, 0.95)
                           for r in rows],
    })
    return densify(df, bucket_seconds, end=latest)


def densify(agg: pd.DataFrame, bucket_seconds: int, end: Optional[float] = None) -> pd.DataFrame:
    """Fill missing minutes with zero traffic, from each service's first minute to `end`."""
    if agg.empty:
        return pd.DataFrame(columns=ROLLUP_COLUMNS)
    end = agg["bucket_start"].max() if end is None else end
    frames = []
    for service, part in agg.groupby("service"):
        full = np.arange(part["bucket_start"].min(), end + bucket_seconds, bucket_seconds, dtype=float)
        part = part.set_index("bucket_start").reindex(full)
        part.index.name = "bucket_start"
        part["service"] = service
        part["requests"] = part["requests"].fillna(0).astype(int)
        part["errors"] = part["errors"].fillna(0).astype(int)
        frames.append(part.reset_index())
    out = pd.concat(frames, ignore_index=True)
    out["p95_latency_ms"] = pd.to_numeric(out["p95_latency_ms"], errors="coerce")
    out["error_rate"] = np.where(out["requests"] > 0, out["errors"] / out["requests"].clip(lower=1), 0.0)
    return out[ROLLUP_COLUMNS].sort_values(["service", "bucket_start"]).reset_index(drop=True)
