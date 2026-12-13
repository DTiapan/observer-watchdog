"""SQLite persistence. Stdlib only: zero setup, free, file-based."""
from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          REAL    NOT NULL,           -- unix epoch seconds (UTC)
    service     TEXT    NOT NULL,
    level       TEXT    NOT NULL,
    status      INTEGER,
    latency_ms  REAL,
    message     TEXT,
    is_error    INTEGER NOT NULL DEFAULT 0,
    fmt         TEXT,
    event_hash  TEXT,                       -- dedup key (see LogRecord.fingerprint)
    ingested_at REAL
);

CREATE TABLE IF NOT EXISTS metrics_minute (      -- RED rollups; detection reads only this
    service     TEXT    NOT NULL,
    minute      REAL    NOT NULL,           -- bucket start, epoch seconds
    requests    INTEGER NOT NULL,           -- Rate
    errors      INTEGER NOT NULL,           -- Errors
    lat_hist    TEXT    NOT NULL,           -- Duration: sparse log-scale histogram (JSON)
    PRIMARY KEY (service, minute)
);
CREATE INDEX IF NOT EXISTS ix_metrics_minute ON metrics_minute(minute);

CREATE TABLE IF NOT EXISTS anomalies (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    service         TEXT NOT NULL,
    bucket_start    REAL NOT NULL,
    requests        INTEGER NOT NULL,
    errors          INTEGER NOT NULL,
    error_rate      REAL NOT NULL,
    p95_latency_ms  REAL,
    error_z         REAL,
    latency_z       REAL,
    p_value         REAL,
    iforest_score   REAL,
    reasons         TEXT NOT NULL,          -- comma-separated
    severity        TEXT NOT NULL,          -- warning | critical
    explanation     TEXT,
    source          TEXT NOT NULL DEFAULT 'rules',   -- rules | ai | both
    ai              TEXT,                   -- AI verdict JSON (category, cause, confidence...)
    created_at      REAL NOT NULL,
    UNIQUE(service, bucket_start)
);

CREATE TABLE IF NOT EXISTS alerts (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    anomaly_id      INTEGER REFERENCES anomalies(id),
    service         TEXT NOT NULL,
    severity        TEXT NOT NULL,
    bucket_start    REAL NOT NULL,
    target          TEXT NOT NULL,
    payload         TEXT NOT NULL,
    alert_uid       TEXT,                   -- stable id sent as X-Observer-Alert-Id (receiver dedup)
    status          TEXT NOT NULL,          -- pending | delivered | dead | suppressed
    next_attempt_at REAL,                   -- when the worker should try again (pending only)
    last_attempt_at REAL,
    delivered_at    REAL,
    http_status     INTEGER,
    attempts        INTEGER NOT NULL DEFAULT 0,
    error           TEXT,
    created_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_alerts_service ON alerts(service, bucket_start);

CREATE TABLE IF NOT EXISTS ai_runs (            -- one row per minute the AI analysed (or failed to)
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    minute          REAL NOT NULL UNIQUE,
    status          TEXT NOT NULL,          -- ok | error | skipped
    model           TEXT,
    latency_ms      INTEGER,
    prompt_tokens   INTEGER,
    completion_tokens INTEGER,
    cost            REAL,
    error           TEXT,
    verdict         TEXT,                   -- validated verdicts JSON
    evidence_chars  INTEGER,
    created_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS webhook_inbox (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    received_at     REAL NOT NULL,
    signature_ok    INTEGER NOT NULL,
    payload         TEXT NOT NULL
);
"""


INDEXES = """
CREATE INDEX IF NOT EXISTS ix_logs_service_ts ON logs(service, ts);
CREATE INDEX IF NOT EXISTS ix_logs_ts ON logs(ts);
CREATE UNIQUE INDEX IF NOT EXISTS ux_logs_event_hash ON logs(event_hash);
CREATE INDEX IF NOT EXISTS ix_alerts_due ON alerts(status, next_attempt_at);
"""

# Columns added after v1. A tiny forward-only migration so existing databases keep working.
MIGRATIONS = {"logs": {"event_hash": "TEXT", "ingested_at": "REAL"},
              "anomalies": {"source": "TEXT NOT NULL DEFAULT 'rules'", "ai": "TEXT"},
              "alerts": {"alert_uid": "TEXT", "next_attempt_at": "REAL", "last_attempt_at": "REAL",
                         "delivered_at": "REAL"}}


def init_db(path: str) -> None:
    if path != ":memory:":
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with connect(path) as conn:
        conn.executescript(SCHEMA)
        for table, cols in MIGRATIONS.items():
            have = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}
            for col, typ in cols.items():
                if col not in have:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")
        conn.executescript(INDEXES)
        # Backfill rollups once for databases created before they existed.
        has_logs = conn.execute("SELECT 1 FROM logs LIMIT 1").fetchone()
        has_rollups = conn.execute("SELECT 1 FROM metrics_minute LIMIT 1").fetchone()
        conn.execute("UPDATE alerts SET status='dead' WHERE status='failed'")  # v0.2 status name
        if has_logs and not has_rollups:
            from .rollups import rebuild
            rebuild(conn)


@contextmanager
def connect(path: str) -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def reset(path: str) -> None:
    with connect(path) as conn:
        for t in ("logs", "metrics_minute", "anomalies", "alerts", "webhook_inbox", "ai_runs"):
            conn.execute(f"DELETE FROM {t}")
