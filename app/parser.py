"""Log parsing: turn heterogeneous raw lines into one normalised record.

Supported formats (auto-detected per line):
  * JSON lines         {"timestamp": "...", "service": "payments", "level": "ERROR", "status": 500, ...}
  * Plain text         2026-12-13T08:00:00Z ERROR [payments] DB timeout status=500 latency_ms=812
  * Nginx/Apache       10.0.0.1 - - [13/Dec/2026:08:00:00 +0000] "GET /api HTTP/1.1" 502 512 "-" "curl" 0.734
                       (optional trailing request_time in seconds)
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
from typing import Iterable, Optional

ERROR_LEVELS = {"ERROR", "CRITICAL", "FATAL", "EMERG", "ALERT", "CRIT", "SEVERE"}
LEVEL_ALIASES = {
    "WARN": "WARNING", "ERR": "ERROR", "CRIT": "CRITICAL", "SEVERE": "ERROR",
    "EMERG": "CRITICAL", "ALERT": "CRITICAL", "INF": "INFO", "DBG": "DEBUG", "TRACE": "DEBUG",
}

TEXT_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?)\s+"
    r"(?P<level>[A-Za-z]+)\s+"
    r"(?:\[(?P<service>[\w.\-/]+)\]\s*)?"
    r"(?P<msg>.*)$"
)
CLF_RE = re.compile(
    r'^(?P<ip>\S+) \S+ \S+ \[(?P<ts>[^\]]+)\] "(?P<req>[^"]*)" (?P<status>\d{3}) (?P<size>\S+)'
    r'(?: "(?P<ref>[^"]*)" "(?P<ua>[^"]*)")?(?:\s+(?P<rt>\d+(?:\.\d+)?))?\s*$'
)
KV_RE = re.compile(r"\b(status|status_code|latency_ms|duration_ms|latency|service)=(\"[^\"]*\"|\S+)")


@dataclass
class LogRecord:
    ts: float
    service: str
    level: str
    status: Optional[int]
    latency_ms: Optional[float]
    message: str
    is_error: bool
    fmt: str
    event_id: Optional[str] = None                     # client-supplied idempotency key
    raw: Optional[str] = None                          # original event/line, canonicalised, for dedup
    warnings: list = field(default_factory=list)       # non-fatal validation notes (not stored)

    def fingerprint(self) -> str:
        """Dedup key. A client-supplied event_id wins; otherwise a hash of the ORIGINAL event
        (canonical JSON / raw line). Hashing the original rather than the normalised fields matters:
        nginx lines have 1-second timestamps, so two real requests often normalise identically
        while their raw lines (client IP, bytes, user agent) still differ."""
        if self.event_id:
            basis = f"id|{self.service}|{self.event_id}"
        elif self.raw is not None:
            basis = f"raw|{self.raw}"
        else:
            basis = (f"c|{self.ts:.6f}|{self.service}|{self.level}|{self.status}|"
                     f"{self.latency_ms}|{self.message}")
        return hashlib.sha256(basis.encode("utf-8", "replace")).hexdigest()

    def as_row(self) -> tuple:
        return (self.ts, self.service, self.level, self.status, self.latency_ms,
                self.message[:2000], int(self.is_error), self.fmt, self.fingerprint())

    def to_dict(self) -> dict:
        return asdict(self)


class ParseError(ValueError):
    pass


def parse_timestamp(value) -> float:
    """Return epoch seconds (UTC) from ISO-8601 strings, CLF strings or epoch numbers."""
    if value is None or value == "":
        raise ParseError("missing timestamp")
    if isinstance(value, bool):
        raise ParseError("bad timestamp: boolean")
    if isinstance(value, (int, float)):
        v = float(value)
        if not math.isfinite(v) or v <= 0:
            raise ParseError(f"bad timestamp: {value!r}")
        if v > 1e17:            # nanoseconds
            return v / 1e9
        if v > 1e14:            # microseconds
            return v / 1e6
        return v / 1000.0 if v > 1e11 else v  # milliseconds vs seconds
    s = str(value).strip()
    if re.fullmatch(r"\d+(\.\d+)?", s):
        return parse_timestamp(float(s))
    try:  # Common Log Format: 13/Dec/2026:08:00:00 +0000
        return datetime.strptime(s, "%d/%b/%Y:%H:%M:%S %z").timestamp()
    except ValueError:
        pass
    s = s.replace(",", ".")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except (ValueError, OverflowError) as exc:
        raise ParseError(f"bad timestamp: {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def normalise_level(level: Optional[str], status: Optional[int]) -> str:
    if level:
        lv = str(level).strip().upper()
        lv = LEVEL_ALIASES.get(lv, lv)
    elif status is not None:
        lv = "ERROR" if status >= 500 else "WARNING" if status >= 400 else "INFO"
    else:
        lv = "INFO"
    return lv


def _is_error(level: str, status: Optional[int]) -> bool:
    # 5xx is a server-side failure regardless of the log level the app chose.
    # 4xx is a client error and intentionally NOT counted (it's not our outage).
    return level in ERROR_LEVELS or (status is not None and status >= 500)


def _to_int(v) -> Optional[int]:
    try:
        return int(str(v).strip('"')) if v is not None and v != "" else None
    except ValueError:
        return None


def _to_float(v) -> Optional[float]:
    try:
        return float(str(v).strip('"').rstrip("ms")) if v is not None and v != "" else None
    except ValueError:
        return None


def _first(d: dict, *keys):
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    return None


TS_KEYS = ("timestamp", "ts", "time", "@timestamp", "datetime")
MAX_MESSAGE_CHARS = 2000
MAX_SERVICE_CHARS = 64
MAX_EVENT_ID_CHARS = 128
MAX_LATENCY_MS = 3_600_000  # 1 hour: anything above is a unit bug, not a slow request


def parse_event(d, default_service: str = "unknown") -> LogRecord:
    """Validate and normalise one structured (JSON object) event.

    Contract (the hardened ingestion path):
      * `timestamp` (or ts/time/@timestamp/datetime) is REQUIRED: ISO-8601 or epoch s/ms/us.
        Events without it are rejected, never stamped with "now": a backfilled file with no
        timestamps would otherwise land in a single minute and look like a giant spike.
      * Optional fields are lenient: an invalid value is dropped (set to null) and reported as a
        warning, so one bad `status` doesn't throw away an otherwise useful event.
    """
    if not isinstance(d, dict):
        raise ParseError(f"event must be a JSON object, got {type(d).__name__}")
    warnings: list[str] = []
    raw_ts = _first(d, *TS_KEYS)
    if isinstance(raw_ts, bool) or isinstance(raw_ts, (dict, list)):
        raise ParseError("timestamp has an invalid type")
    if raw_ts is None:
        raise ParseError("missing timestamp")
    ts = parse_timestamp(raw_ts)

    raw_status = _first(d, "status", "status_code", "http_status", "code")
    status = None if isinstance(raw_status, bool) else _to_int(raw_status)
    if raw_status is not None and (status is None or not 100 <= status <= 599):
        warnings.append(f"status {raw_status!r} ignored (expected 100-599)")
        status = None

    raw_lat = _first(d, "latency_ms", "duration_ms", "response_time_ms", "elapsed_ms")
    latency = None if isinstance(raw_lat, bool) else _to_float(raw_lat)
    if raw_lat is None:
        raw_lat = _first(d, "latency", "duration", "response_time")
        secs = None if isinstance(raw_lat, bool) else _to_float(raw_lat)
        latency = secs * 1000 if secs is not None and secs < 100 else secs
    if raw_lat is not None and (latency is None or not 0 <= latency <= MAX_LATENCY_MS
                                or latency != latency):
        warnings.append(f"latency {raw_lat!r} ignored (expected 0-{MAX_LATENCY_MS} ms)")
        latency = None

    raw_level = _first(d, "level", "severity", "lvl", "loglevel")
    if raw_level is not None and not isinstance(raw_level, str):
        warnings.append(f"level {raw_level!r} ignored (expected a string)")
        raw_level = None
    level = normalise_level(raw_level, status)

    raw_service = _first(d, "service", "app", "component", "logger")
    if raw_service is not None and not isinstance(raw_service, str):
        warnings.append(f"service {raw_service!r} ignored (expected a string)")
        raw_service = None
    service = (raw_service or "").strip() or default_service
    if len(service) > MAX_SERVICE_CHARS:
        raise ParseError(f"service name longer than {MAX_SERVICE_CHARS} chars")

    raw_msg = _first(d, "message", "msg", "error", "event")
    msg = raw_msg if isinstance(raw_msg, str) else ("" if raw_msg is None else json.dumps(raw_msg)[:MAX_MESSAGE_CHARS])
    if len(msg) > MAX_MESSAGE_CHARS:
        warnings.append(f"message truncated to {MAX_MESSAGE_CHARS} chars")
        msg = msg[:MAX_MESSAGE_CHARS]

    event_id = _first(d, "event_id", "id", "log_id")
    if event_id is not None:
        event_id = str(event_id)
        if len(event_id) > MAX_EVENT_ID_CHARS:
            raise ParseError(f"event_id longer than {MAX_EVENT_ID_CHARS} chars")

    rec = LogRecord(ts, service, level, status, latency, msg, _is_error(level, status), "json")
    rec.event_id = event_id
    rec.raw = json.dumps(d, sort_keys=True, separators=(",", ":"), default=str)
    rec.warnings = warnings
    return rec


def _parse_json(line: str, default_service: str) -> LogRecord:
    try:
        d = json.loads(line)
    except json.JSONDecodeError as exc:
        raise ParseError(f"invalid JSON: {exc.msg}") from exc
    return parse_event(d, default_service)


def _parse_text(m: re.Match, default_service: str) -> LogRecord:
    msg = m.group("msg").strip()
    kv = {k: v.strip('"') for k, v in KV_RE.findall(msg)}
    status = _to_int(kv.get("status") or kv.get("status_code"))
    latency = _to_float(kv.get("latency_ms") or kv.get("duration_ms") or kv.get("latency"))
    service = m.group("service") or kv.get("service") or default_service
    level = normalise_level(m.group("level"), status)
    clean_msg = re.sub(r"\s+", " ", KV_RE.sub("", msg)).strip() or msg  # keep the human part only
    return LogRecord(parse_timestamp(m.group("ts")), service, level, status, latency, clean_msg,
                     _is_error(level, status), "text")


def _parse_clf(m: re.Match, default_service: str) -> LogRecord:
    status = int(m.group("status"))
    rt = m.group("rt")
    latency = float(rt) * 1000 if rt else None
    level = normalise_level(None, status)
    return LogRecord(parse_timestamp(m.group("ts")), default_service, level, status, latency,
                     m.group("req"), _is_error(level, status), "clf")


def parse_line(line: str, default_service: str = "unknown") -> LogRecord:
    line = line.strip()
    if not line:
        raise ParseError("empty line")
    if line.startswith("{"):
        return _parse_json(line, default_service)  # raw = canonical JSON, so key order doesn't matter
    m = TEXT_RE.match(line)
    rec = _parse_text(m, default_service) if m else None
    if rec is None:
        m = CLF_RE.match(line)
        rec = _parse_clf(m, default_service) if m else None
    if rec is None:
        raise ParseError("unrecognised log format")
    rec.raw = f"{default_service}|{line}" if rec.fmt == "clf" else line
    return rec


def parse_lines(lines: Iterable[str], default_service: str = "unknown"):
    """Parse many lines. Returns (records, errors) where errors are (line_no, reason)."""
    records, errors = [], []
    for i, line in enumerate(lines, start=1):
        if not line or not line.strip():
            continue
        try:
            records.append(parse_line(line, default_service))
        except ParseError as exc:
            errors.append((i, str(exc)))
    return records, errors
