"""Log parsing: turn heterogeneous raw lines into one normalised record.

Supported formats (auto-detected per line):
  * JSON lines         {"timestamp": "...", "service": "payments", "level": "ERROR", "status": 500, ...}
  * Plain text         2026-12-13T08:00:00Z ERROR [payments] DB timeout status=500 latency_ms=812
  * Nginx/Apache       10.0.0.1 - - [13/Dec/2026:08:00:00 +0000] "GET /api HTTP/1.1" 502 512 "-" "curl" 0.734
                       (optional trailing request_time in seconds)
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, asdict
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

    def as_row(self) -> tuple:
        return (self.ts, self.service, self.level, self.status, self.latency_ms,
                self.message[:1000], int(self.is_error), self.fmt)

    def to_dict(self) -> dict:
        return asdict(self)


class ParseError(ValueError):
    pass


def parse_timestamp(value) -> float:
    """Return epoch seconds (UTC) from ISO-8601 strings, CLF strings or epoch numbers."""
    if value is None or value == "":
        raise ParseError("missing timestamp")
    if isinstance(value, (int, float)):
        v = float(value)
        return v / 1000.0 if v > 1e11 else v  # tolerate epoch millis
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
    except ValueError as exc:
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


def _parse_json(line: str, default_service: str) -> LogRecord:
    try:
        d = json.loads(line)
    except json.JSONDecodeError as exc:
        raise ParseError(f"invalid JSON: {exc.msg}") from exc
    if not isinstance(d, dict):
        raise ParseError("JSON line is not an object")
    ts = parse_timestamp(_first(d, "timestamp", "ts", "time", "@timestamp", "datetime"))
    status = _to_int(_first(d, "status", "status_code", "http_status", "code"))
    latency = _to_float(_first(d, "latency_ms", "duration_ms", "response_time_ms", "elapsed_ms"))
    if latency is None:
        secs = _to_float(_first(d, "latency", "duration", "response_time"))
        latency = secs * 1000 if secs is not None and secs < 100 else secs
    level = normalise_level(_first(d, "level", "severity", "lvl", "loglevel"), status)
    service = str(_first(d, "service", "app", "component", "logger") or default_service)
    msg = str(_first(d, "message", "msg", "error", "event") or "")
    return LogRecord(ts, service, level, status, latency, msg, _is_error(level, status), "json")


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
        return _parse_json(line, default_service)
    m = TEXT_RE.match(line)
    if m:
        return _parse_text(m, default_service)
    m = CLF_RE.match(line)
    if m:
        return _parse_clf(m, default_service)
    raise ParseError("unrecognised log format")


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
