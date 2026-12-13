"""Synthetic log generator with injectable incidents (used by scripts, the /simulate API and tests).

Each service emits a different log format on purpose, to exercise the parser:
  api-gateway -> nginx combined log format,  auth -> plain text,  payments/inventory -> JSON lines.
"""
from __future__ import annotations

import json
import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timezone


@dataclass
class ServiceProfile:
    name: str
    fmt: str               # clf | text | json
    rpm: float             # mean requests per minute
    error_rate: float      # baseline 5xx / ERROR probability
    latency_ms: float      # median latency
    error_messages: list[str] = field(default_factory=list)


DEFAULT_SERVICES = [
    ServiceProfile("api-gateway", "clf", 120, 0.008, 45,
                   ["GET /api/orders HTTP/1.1", "POST /api/checkout HTTP/1.1"]),
    ServiceProfile("auth", "text", 80, 0.01, 60,
                   ["token validation failed: upstream timeout", "LDAP bind error"]),
    ServiceProfile("payments", "json", 60, 0.012, 110,
                   ["card processor returned 503", "idempotency key conflict"]),
    ServiceProfile("inventory", "json", 40, 0.01, 70,
                   ["stock reservation failed", "cache miss storm"]),
]


@dataclass
class Incident:
    service: str
    start_offset_min: float     # minutes after the generation start
    duration_min: float
    error_rate: float | None = None       # override error probability during the incident
    latency_multiplier: float = 1.0
    traffic_multiplier: float = 1.0
    message: str | None = None            # dominant error message during the incident
    label: str = ""


def default_incidents(minutes: int) -> list[Incident]:
    """Three incidents placed relative to the end of the window so they are always visible."""
    return [
        Incident("auth", minutes - 110, 6, error_rate=0.04, latency_multiplier=7.0,
                 message="token validation failed: upstream timeout", label="auth latency regression"),
        Incident("inventory", minutes - 75, 5, error_rate=0.12,
                 message="stock reservation failed: deadlock detected", label="inventory deadlocks"),
        Incident("payments", minutes - 40, 8, error_rate=0.38, latency_multiplier=2.0,
                 message="DB connection pool exhausted (timeout=5000ms)", label="payments DB outage"),
    ]


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _clf_time(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%d/%b/%Y:%H:%M:%S +0000")


def _format(p: ServiceProfile, ts: float, is_err: bool, latency: float, msg: str, rng: random.Random) -> str:
    if p.fmt == "clf":
        status = rng.choice([500, 502, 503, 504]) if is_err else rng.choice([200] * 12 + [201, 204, 304, 404])
        ip = f"10.0.{rng.randint(0, 255)}.{rng.randint(1, 254)}"
        return (f'{ip} - - [{_clf_time(ts)}] "{msg}" {status} {rng.randint(200, 9000)} "-" '
                f'"Mozilla/5.0" {latency / 1000:.3f}')
    if p.fmt == "text":
        level = "ERROR" if is_err else rng.choice(["INFO"] * 9 + ["WARN"])
        status = 500 if is_err else 200
        return f"{_iso(ts)} {level} [{p.name}] {msg} status={status} latency_ms={latency:.1f}"
    status = 500 if is_err else 200
    return json.dumps({"timestamp": _iso(ts), "service": p.name, "level": "ERROR" if is_err else "INFO",
                       "status": status, "latency_ms": round(latency, 1), "message": msg})


def generate(start_ts: float, end_ts: float, incidents: list[Incident] | None = None,
             services: list[ServiceProfile] | None = None, seed: int | None = 7,
             origin_ts: float | None = None) -> list[str]:
    """Generate log lines between start_ts and end_ts (epoch seconds), sorted by time.

    Incident offsets are measured from `origin_ts` (defaults to start_ts), which lets a live
    stream generate small consecutive slices while keeping one fixed incident timeline."""
    origin = start_ts if origin_ts is None else origin_ts
    rng = random.Random(seed)
    services = services or DEFAULT_SERVICES
    incidents = incidents or []
    out: list[tuple[float, str]] = []
    minute = math.floor(start_ts / 60) * 60
    while minute < end_ts:
        offset_min = (minute - origin) / 60.0
        for p in services:
            active = [i for i in incidents if i.service == p.name
                      and i.start_offset_min <= offset_min < i.start_offset_min + i.duration_min]
            err = p.error_rate
            lat_mult, traffic_mult, inc_msg = 1.0, 1.0, None
            for i in active:
                err = i.error_rate if i.error_rate is not None else err
                lat_mult *= i.latency_multiplier
                traffic_mult *= i.traffic_multiplier
                inc_msg = i.message or inc_msg
            # gentle daily-ish wave + noise so the baseline isn't perfectly flat
            wave = 1.0 + 0.15 * math.sin(2 * math.pi * (minute % 86400) / 7200)
            n = max(0, int(rng.gauss(p.rpm * wave * traffic_mult, math.sqrt(p.rpm))))
            for _ in range(n):
                ts = minute + rng.random() * 60
                if ts < start_ts or ts >= end_ts:
                    continue
                is_err = rng.random() < err
                latency = rng.lognormvariate(math.log(p.latency_ms * lat_mult), 0.35)
                if p.fmt == "clf":
                    msg = rng.choice(p.error_messages)
                elif is_err:
                    msg = inc_msg if inc_msg and rng.random() < 0.85 else rng.choice(p.error_messages)
                else:
                    msg = "request completed"
                out.append((ts, _format(p, ts, is_err, latency, msg, rng)))
        minute += 60
    out.sort(key=lambda x: x[0])
    return [line for _, line in out]
