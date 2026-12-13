"""Log ingestion component: request contract, validation, limits, dedup and storage.

Request formats accepted by POST /ingest
  * application/json (the hardened, primary contract)
        {"events": [{...}, {...}], "default_service": "checkout"}    structured events
        {"lines":  ["raw line", ...], "default_service": "..."}       raw lines (legacy / mixed formats)
  * application/x-ndjson or text/plain: one log line per line, any supported format (best effort)

Outcome semantics
  * The batch is validated event by event. Good events are stored even if others fail
    (partial success). Every rejected event is reported with its index and reason.
  * Duplicates (same event_id, or same normalised content) are skipped, which makes client
    retries safe: re-sending a batch after a timeout never double-counts errors.
  * All accepted events of one request are written in a single transaction: all or nothing.
"""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

from . import rollups
from .config import Settings
from .db import connect
from .parser import LogRecord, ParseError, parse_event, parse_line

MAX_REPORTED_ERRORS = 50


class IngestError(Exception):
    """A request-level failure: the whole request is refused with `status_code`."""

    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.message = message


@dataclass
class IngestResult:
    request_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    received: int = 0
    accepted: int = 0
    duplicates: int = 0
    rejected: int = 0
    errors: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    warning_count: int = 0

    def reject(self, index: int, reason: str) -> None:
        self.rejected += 1
        if len(self.errors) < MAX_REPORTED_ERRORS:
            self.errors.append({"index": index, "reason": reason})

    def warn(self, index: int, notes: list[str]) -> None:
        self.warning_count += len(notes)
        for n in notes:
            if len(self.warnings) < MAX_REPORTED_ERRORS:
                self.warnings.append({"index": index, "warning": n})

    def to_dict(self) -> dict:
        return {"request_id": self.request_id, "received": self.received, "accepted": self.accepted,
                "duplicates": self.duplicates, "rejected": self.rejected, "errors": self.errors,
                "warning_count": self.warning_count, "warnings": self.warnings}


# ------------------------------------------------------------------ request decoding
def decode_body(body: bytes, content_type: str, s: Settings,
                query_default_service: str = "unknown") -> tuple[list[Any], str, str]:
    """Turn a raw HTTP body into (items, default_service, kind). kind = 'events' | 'lines'.

    Raises IngestError for request-level problems (400/413/415/422)."""
    if len(body) > s.max_body_bytes:
        raise IngestError(413, f"body exceeds {s.max_body_bytes} bytes; split it into smaller batches")
    if not body.strip():
        raise IngestError(400, "empty request body")
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise IngestError(400, f"body is not valid UTF-8 (byte {exc.start})") from exc

    ctype = (content_type or "").split(";")[0].strip().lower()
    if ctype == "application/json":
        try:
            doc = json.loads(text)
        except json.JSONDecodeError as exc:
            raise IngestError(400, f"malformed JSON: {exc.msg} at line {exc.lineno} col {exc.colno}") from exc
        if not isinstance(doc, dict):
            raise IngestError(422, 'body must be a JSON object like {"events": [...]}')
        has_events, has_lines = "events" in doc, "lines" in doc
        if has_events == has_lines:
            raise IngestError(422, 'provide exactly one of "events" (objects) or "lines" (strings)')
        kind = "events" if has_events else "lines"
        items = doc[kind]
        if not isinstance(items, list):
            raise IngestError(422, f'"{kind}" must be a list')
        svc = doc.get("default_service", "unknown")
        if not isinstance(svc, str) or not svc.strip() or len(svc) > 64:
            raise IngestError(422, '"default_service" must be a non-empty string of at most 64 chars')
        default_service = svc.strip()
    elif ctype in ("application/x-ndjson", "application/jsonl", "text/plain"):
        items, kind, default_service = text.splitlines(), "lines", query_default_service
    else:
        raise IngestError(415, "use application/json, application/x-ndjson or text/plain")

    if kind == "lines":
        items = [x for x in items if not (isinstance(x, str) and not x.strip())]  # skip blank lines
    if not items:
        raise IngestError(422, f'no {kind} to ingest')
    if len(items) > s.max_events_per_request:
        raise IngestError(413, f"{len(items)} {kind} exceeds the limit of {s.max_events_per_request} per request")
    return items, default_service, kind


# ------------------------------------------------------------------ validation
def _check_time_window(rec: LogRecord, now: float, s: Settings) -> Optional[str]:
    if rec.ts > now + s.max_future_skew_seconds:
        return f"timestamp is {rec.ts - now:.0f}s in the future (max skew {s.max_future_skew_seconds}s)"
    if s.max_event_age_seconds and rec.ts < now - s.max_event_age_seconds:
        return f"timestamp is older than {s.max_event_age_seconds // 3600}h retention window"
    return None


def validate(items: Iterable[Any], kind: str, default_service: str, s: Settings,
             now: Optional[float] = None, result: Optional[IngestResult] = None
             ) -> tuple[list[LogRecord], IngestResult]:
    now = time.time() if now is None else now
    result = result or IngestResult()
    records: list[LogRecord] = []
    for i, item in enumerate(items):
        result.received += 1
        try:
            if kind == "events":
                rec = parse_event(item, default_service or "unknown")
            else:
                if not isinstance(item, str):
                    raise ParseError(f"line must be a string, got {type(item).__name__}")
                rec = parse_line(item, default_service or "unknown")
        except ParseError as exc:
            result.reject(i, str(exc))
            continue
        problem = _check_time_window(rec, now, s)
        if problem:
            result.reject(i, problem)
            continue
        if rec.warnings:
            result.warn(i, rec.warnings)
        records.append(rec)
    return records, result


# ------------------------------------------------------------------ storage
def store(records: list[LogRecord], s: Settings) -> tuple[int, int]:
    """Insert records, skipping duplicates, and fold the inserted ones into the per-minute rollups.
    Returns (inserted, duplicates). Raw rows and rollups commit together or not at all."""
    if not records:
        return 0, 0
    now = time.time()
    sql = ("INSERT OR IGNORE INTO logs(ts, service, level, status, latency_ms, message, is_error, fmt, "
           "event_hash, ingested_at) VALUES (?,?,?,?,?,?,?,?,?,?)")
    try:
        with connect(s.db_path) as conn:
            inserted = [r for r in records if conn.execute(sql, r.as_row() + (now,)).rowcount]
            rollups.apply(conn, inserted, s.bucket_seconds)
    except sqlite3.OperationalError as exc:  # locked / disk full / read-only
        raise IngestError(503, f"storage unavailable, retry later ({exc})") from exc
    return len(inserted), len(records) - len(inserted)


def ingest_items(items: list[Any], kind: str, default_service: str, s: Settings,
                 now: Optional[float] = None) -> IngestResult:
    records, result = validate(items, kind, default_service, s, now)
    result.accepted, result.duplicates = store(records, s)
    return result
