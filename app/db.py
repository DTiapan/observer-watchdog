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
    fmt         TEXT
);
CREATE INDEX IF NOT EXISTS ix_logs_service_ts ON logs(service, ts);
CREATE INDEX IF NOT EXISTS ix_logs_ts ON logs(ts);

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
    status          TEXT NOT NULL,          -- delivered | failed | suppressed
    http_status     INTEGER,
    attempts        INTEGER NOT NULL DEFAULT 0,
    error           TEXT,
    created_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_alerts_service ON alerts(service, bucket_start);

CREATE TABLE IF NOT EXISTS webhook_inbox (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    received_at     REAL NOT NULL,
    signature_ok    INTEGER NOT NULL,
    payload         TEXT NOT NULL
);
"""


def init_db(path: str) -> None:
    if path != ":memory:":
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with connect(path) as conn:
        conn.executescript(SCHEMA)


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
        for t in ("logs", "anomalies", "alerts", "webhook_inbox"):
            conn.execute(f"DELETE FROM {t}")
