"""AI analysis layer: an LLM (via OpenRouter) reviews compact RED evidence and returns verdicts.

Why evidence instead of raw logs: one call per evaluated minute costs the same whether the minute
had 50 or 50,000 log lines. The model sees, per service:
  * the last 15 minutes of Rate / Errors / Duration and their baselines,
  * what the deterministic rule layer found (z-scores, binomial p-values),
  * the top error-message *templates* (numbers, ids and IPs masked) and which ones are new.

It returns a strict JSON verdict per service: anomalous?, severity, confidence, category,
probable cause, correlated services. Every claim is validated against the stored numbers before
it can raise or suppress an alert (see `validate`).

Resilience: no API key, timeouts, HTTP errors, refusals, invalid JSON, an open circuit breaker or
an exhausted daily budget all degrade to "AI unavailable", and the rule layer decides alone.
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional

import numpy as np
import pandas as pd

from .config import Settings
from .db import connect

log = logging.getLogger("observer")

CATEGORIES = ["dependency_failure", "deployment_regression", "capacity_saturation", "traffic_loss",
              "traffic_surge", "client_errors", "data_issue", "noise", "other"]

VERDICT_SCHEMA: dict = {
    "type": "object",
    "additionalProperties": False,
    "required": ["summary", "services"],
    "properties": {
        "summary": {"type": "string", "description": "One or two sentences on overall system health."},
        "services": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["service", "anomalous", "severity", "confidence", "category",
                             "probable_cause", "evidence", "correlated_services"],
                "properties": {
                    "service": {"type": "string"},
                    "anomalous": {"type": "boolean"},
                    "severity": {"type": "string", "enum": ["none", "warning", "critical"]},
                    "confidence": {"type": "number"},
                    "category": {"type": "string", "enum": CATEGORIES},
                    "probable_cause": {"type": "string"},
                    "evidence": {"type": "array", "items": {"type": "string"}},
                    "correlated_services": {"type": "array", "items": {"type": "string"}},
                },
            },
        },
    },
}

SYSTEM_PROMPT = """You are the on-call SRE analyst inside an observability watchdog.
Every minute you receive compact evidence about each service's RED metrics (Rate = requests/min,
Errors = error rate, Duration = p95 latency in ms), their recent baselines, findings from a
deterministic statistical rule layer, and the top error-message templates (numbers masked;
"new": true means the template did not appear in the previous hour).

For EVERY service in the evidence, decide whether it is anomalous *at the evaluated minute*.
- Ground every claim in the numbers provided. Quote the figures you rely on in `evidence`.
- Rule findings are strong but not infallible signals: a statistically significant blip on tiny
  traffic can be noise; a new error template with rising errors can matter before rules fire.
- `severity`: "critical" = users are clearly affected now (outage, large error share, traffic gone,
  multi-x latency); "warning" = degradation worth a human look; "none" when not anomalous.
- `confidence` is 0..1.
- `category`: pick the closest; use "noise" when you judge a rule finding to be a false alarm.
- `probable_cause`: one sentence an on-call engineer can act on (e.g. "DB connection pool
  exhaustion in payments; upstream services healthy"). Do not invent components that are not
  in the evidence.
- `correlated_services`: other services in the evidence that show the same incident.
Be concise. Return only the JSON object required by the schema."""

_MASKS = [
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<uuid>"),
    (re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b"), "<ip>"),
    (re.compile(r"\b0x[0-9a-f]+\b|\b[0-9a-f]{12,}\b", re.I), "<hex>"),
    (re.compile(r"\d+(?:\.\d+)?"), "<n>"),
]


def template(message: str) -> str:
    """Mask the variable parts of a log message so identical errors group together."""
    t = message or ""
    for rx, repl in _MASKS:
        t = rx.sub(repl, t)
    return re.sub(r"\s+", " ", t).strip()[:200]


# ----------------------------------------------------------------------------- evidence
def _r(x, nd=1):
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return None
    return round(float(x), nd)


def _templates(conn, service: str, minute: float, bucket_seconds: int) -> list[dict]:
    end = minute + bucket_seconds
    recent = conn.execute("SELECT message FROM logs WHERE service=? AND is_error=1 AND ts>=? AND ts<?",
                          (service, end - 5 * 60, end)).fetchall()
    if not recent:
        return []
    counts: dict[str, int] = {}
    for r in recent:
        t = template(r["message"])
        counts[t] = counts.get(t, 0) + 1
    seen = {template(r["message"]) for r in conn.execute(
        "SELECT DISTINCT message FROM logs WHERE service=? AND is_error=1 AND ts>=? AND ts<? LIMIT 500",
        (service, end - 65 * 60, end - 5 * 60))}
    top = sorted(counts.items(), key=lambda kv: -kv[1])[:4]
    return [{"t": t, "count": c, "new": t not in seen} for t, c in top]


def prescreen(row: Any, s: Settings) -> bool:
    """Is this service-minute worth asking the AI about? A rule finding, or a metric that is
    elevated (z >= 2) AND above the same absolute floors the rules use. Without the floors,
    ordinary jitter (z >= 2 happens ~2% of minutes per metric) would trigger a paid call every few
    minutes on perfectly healthy traffic."""
    if getattr(row, "reasons", ""):
        return True
    ez, lz = getattr(row, "error_z", None), getattr(row, "latency_z", None)
    pv = getattr(row, "p_value", None)
    if ez is not None and not pd.isna(ez) and ez >= 2.0 and row.requests >= s.min_requests \
            and row.error_rate >= s.min_error_rate and pv is not None and not pd.isna(pv) and pv < 1e-2:
        return True  # "suspicious but not yet significant": p < 1% where the rules demand p < 0.01%
    return bool(lz is not None and not pd.isna(lz) and lz >= 2.0 and row.requests >= s.min_requests
                and (row.p95_latency_ms or 0) >= s.min_latency_ms)


def build_evidence(scored: pd.DataFrame, minute: float, s: Settings, conn) -> dict:
    """Compact evidence for one evaluated minute, covering every service (~2-3k tokens)."""
    services = []
    window = scored[(scored["bucket_start"] > minute - 15 * s.bucket_seconds) & (scored["bucket_start"] <= minute)]
    for svc, part in window.groupby("service"):
        part = part.sort_values("bucket_start")
        cur = part[part["bucket_start"] == minute]
        if cur.empty:
            continue
        c = cur.iloc[0]
        services.append({
            "service": svc,
            "at_minute": {"rate": int(c["requests"]), "errors": int(c["errors"]),
                          "error_rate": _r(c["error_rate"], 4), "p95_ms": _r(c["p95_latency_ms"])},
            "last_15m": {"rate": [int(x) for x in part["requests"]],
                         "error_rate": [_r(x, 3) for x in part["error_rate"]],
                         "p95_ms": [_r(x, 0) for x in part["p95_latency_ms"]]},
            "baseline": {"rate": _r(c.get("baseline_rate")), "error_rate": _r(c.get("baseline_error_rate"), 4),
                         "p95_ms": _r(c.get("baseline_p95_ms"))},
            "rule_findings": {"reasons": [x for x in (c.get("reasons") or "").split(",") if x],
                              "severity": c.get("severity"), "error_z": _r(c.get("error_z"), 1),
                              "latency_z": _r(c.get("latency_z"), 1), "rate_z": _r(c.get("rate_z"), 1),
                              "binomial_p": None if pd.isna(c.get("p_value")) or c.get("p_value") is None
                              else float(f"{c.get('p_value'):.2e}")},
            "error_templates": _templates(conn, svc, minute, s.bucket_seconds),
        })
    iso = pd.Timestamp(minute, unit="s", tz="UTC").isoformat()
    return {"evaluated_minute_utc": iso, "bucket_seconds": s.bucket_seconds, "services": services}


# ----------------------------------------------------------------------------- the LLM call
class AIUnavailable(Exception):
    """Any reason the AI could not produce a usable verdict. The rule layer takes over."""


def _call_llm(evidence: dict, s: Settings) -> tuple[str, dict]:
    """One OpenRouter chat completion with a strict JSON-schema response format.
    Returns (raw JSON text, usage). Raises AIUnavailable on any failure."""
    try:
        from openrouter import OpenRouter, errors
    except ImportError as exc:  # pragma: no cover - dependency missing
        raise AIUnavailable("openrouter SDK not installed") from exc
    try:
        with OpenRouter(api_key=s.openrouter_api_key, x_open_router_title="Observer Watchdog",
                        timeout_ms=int(s.ai_timeout_seconds * 1000)) as client:
            res = client.chat.send(
                model=s.ai_model,
                messages=[{"role": "system", "content": SYSTEM_PROMPT},
                          {"role": "user", "content": json.dumps(evidence, separators=(",", ":"))}],
                response_format={"type": "json_schema",
                                 "json_schema": {"name": "watchdog_verdict", "strict": True,
                                                 "schema": VERDICT_SCHEMA}},
                max_tokens=s.ai_max_tokens,
                stream=False,
            )
    except errors.OpenRouterError as exc:
        raise AIUnavailable(f"OpenRouter HTTP {getattr(exc, 'status_code', '?')}: {str(exc)[:200]}") from exc
    except Exception as exc:  # network errors, timeouts, SDK validation errors
        raise AIUnavailable(f"{type(exc).__name__}: {str(exc)[:200]}") from exc
    if not res.choices:
        raise AIUnavailable("empty response")
    choice = res.choices[0]
    if choice.finish_reason in ("content_filter", "error"):
        raise AIUnavailable(f"model stopped: {choice.finish_reason}")
    content = choice.message.content
    if isinstance(content, list):  # content parts
        content = "".join(getattr(p, "text", "") or "" for p in content)
    if not content:
        raise AIUnavailable(f"no content (finish_reason={choice.finish_reason})")
    u = res.usage
    usage = {"prompt_tokens": getattr(u, "prompt_tokens", None), "completion_tokens": getattr(u, "completion_tokens", None),
             "cost": getattr(u, "cost", None) if u is not None and isinstance(getattr(u, "cost", None), (int, float)) else None,
             "model": res.model}
    return content, usage


def parse_verdict(text: str) -> dict:
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        m = re.search(r"\{.*\}", text, re.S)  # tolerate prose / code fences around the JSON
        if not m:
            raise AIUnavailable("response is not JSON")
        try:
            data = json.loads(m.group(0))
        except json.JSONDecodeError as exc:
            raise AIUnavailable("response is not valid JSON") from exc
    if not isinstance(data, dict) or not isinstance(data.get("services"), list):
        raise AIUnavailable("response does not match the verdict schema")
    return data


def validate(verdict: dict, evidence: dict, s: Settings) -> tuple[dict, list[str]]:
    """Keep only claims the evidence supports. Returns ({service: verdict}, [rejection notes])."""
    by_service = {e["service"]: e for e in evidence["services"]}
    ok: dict = {}
    notes: list[str] = []
    for v in verdict.get("services", []):
        if not isinstance(v, dict):
            continue
        svc = v.get("service")
        ev = by_service.get(svc)
        if ev is None:
            notes.append(f"dropped unknown service {svc!r}")
            continue
        try:
            conf = float(v.get("confidence", 0))
        except (TypeError, ValueError):
            conf = 0.0
        v["confidence"] = min(1.0, max(0.0, conf))
        sev = v.get("severity") if v.get("severity") in ("none", "warning", "critical") else "warning"
        v["severity"] = sev
        if v.get("category") not in CATEGORIES:
            v["category"] = "other"
        v["correlated_services"] = [c for c in v.get("correlated_services") or [] if c in by_service and c != svc]
        rf = ev["rule_findings"]
        elevated = bool(rf["reasons"]) or any((rf.get(k) or 0) >= 2.0 for k in ("error_z", "latency_z")) \
            or abs(rf.get("rate_z") or 0) >= 3.0 or any(t.get("new") for t in ev["error_templates"])
        if v.get("anomalous") and not elevated:
            notes.append(f"rejected {svc}: anomalous claim with no supporting signal in the data")
            v["anomalous"], v["severity"] = False, "none"
        if v.get("anomalous") and sev == "critical" and not rf["reasons"] \
                and (ev["at_minute"]["error_rate"] or 0) < s.critical_error_rate:
            v["severity"] = "warning"   # critical needs hard evidence, not just an opinion
            notes.append(f"capped {svc} to warning: no rule finding behind a critical claim")
        if not v.get("anomalous"):
            v["severity"] = "none"
        ok[svc] = v
    return ok, notes


# ----------------------------------------------------------------------------- orchestration
_breaker = {"failures": 0, "open_until": 0.0}
_breaker_lock = threading.Lock()


def reset_state() -> None:
    with _breaker_lock:
        _breaker.update(failures=0, open_until=0.0)


def status(s: Settings) -> dict:
    with connect(s.db_path) as conn:
        day = conn.execute("SELECT COUNT(*) n, COALESCE(SUM(cost),0) c, SUM(status='ok') ok FROM ai_runs "
                           "WHERE created_at >= ?", (time.time() - 86400,)).fetchone()
        last = conn.execute("SELECT status, error, model, created_at FROM ai_runs ORDER BY id DESC LIMIT 1").fetchone()
    mode = "disabled" if not s.openrouter_api_key else \
        "circuit_open" if _breaker["open_until"] > time.time() else \
        "budget_exceeded" if day["c"] >= s.ai_daily_budget_usd else "active"
    return {"mode": mode, "model": s.ai_model, "decision_mode": s.ai_decision_mode,
            "calls_24h": day["n"], "ok_24h": day["ok"] or 0, "cost_24h_usd": round(day["c"], 4),
            "daily_budget_usd": s.ai_daily_budget_usd,
            "last": dict(last) if last else None}


def _record(s: Settings, minute: float, status_: str, *, model=None, latency_ms=None, usage=None,
            error=None, verdict=None, evidence_chars=None) -> None:
    usage = usage or {}
    with connect(s.db_path) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO ai_runs(minute, status, model, latency_ms, prompt_tokens, completion_tokens, "
            "cost, error, verdict, evidence_chars, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (minute, status_, model or s.ai_model, latency_ms, usage.get("prompt_tokens"),
             usage.get("completion_tokens"), usage.get("cost"), error,
             json.dumps(verdict) if verdict is not None else None, evidence_chars, time.time()))


def analyse_minute(scored: pd.DataFrame, minute: float, s: Settings) -> Optional[dict]:
    """Evidence -> LLM -> validated verdicts for one minute. Returns None if the AI is unavailable."""
    if not s.openrouter_api_key:
        return None
    if _breaker["open_until"] > time.time():
        _record(s, minute, "skipped", error="circuit breaker open")
        return None
    if status(s)["cost_24h_usd"] >= s.ai_daily_budget_usd:
        _record(s, minute, "skipped", error="daily AI budget exhausted")
        return None
    with connect(s.db_path) as conn:
        evidence = build_evidence(scored, minute, s, conn)
    if not evidence["services"]:
        return None
    t0 = time.time()
    try:
        text, usage = _call_llm(evidence, s)
        verdicts, notes = validate(parse_verdict(text), evidence, s)
    except AIUnavailable as exc:
        with _breaker_lock:
            _breaker["failures"] += 1
            if _breaker["failures"] >= s.ai_breaker_threshold:
                _breaker["open_until"] = time.time() + s.ai_breaker_cooldown_seconds
                _breaker["failures"] = 0
        _record(s, minute, "error", latency_ms=int((time.time() - t0) * 1000), error=str(exc),
                evidence_chars=len(json.dumps(evidence)))
        log.warning("AI layer unavailable for minute %s: %s", minute, exc)
        return None
    with _breaker_lock:
        _breaker["failures"] = 0
    result = {"verdicts": verdicts, "notes": notes, "model": usage.get("model") or s.ai_model}
    _record(s, minute, "ok", model=result["model"], latency_ms=int((time.time() - t0) * 1000), usage=usage,
            verdict={"services": verdicts, "notes": notes}, evidence_chars=len(json.dumps(evidence)))
    return result


def choose_minutes(scored: pd.DataFrame, closed_before: float, s: Settings) -> list[float]:
    """Which minutes to send to the AI this run: the onset minute of each run of 'interesting'
    minutes (prescreen), not analysed before, most recent first, capped per run."""
    if scored.empty or not s.openrouter_api_key:
        return []
    closed = scored[scored["bucket_start"] + s.bucket_seconds <= closed_before]
    flagged = sorted({float(r.bucket_start) for r in closed.itertuples() if prescreen(r, s)})
    onsets = [m for i, m in enumerate(flagged) if i == 0 or m - flagged[i - 1] > s.bucket_seconds * 3]
    if not onsets:
        return []
    with connect(s.db_path) as conn:
        done = {r["minute"] for r in conn.execute(
            f"SELECT minute FROM ai_runs WHERE status='ok' AND minute IN ({','.join('?' * len(onsets))})", onsets)}
    todo = [m for m in reversed(onsets) if m not in done]
    return todo[: s.ai_max_calls_per_run]


def analyse(scored: pd.DataFrame, minutes: list[float], s: Settings) -> dict[float, dict]:
    """Analyse several minutes in parallel (bounded). Returns {minute: result} for successes."""
    if not minutes:
        return {}
    out: dict[float, dict] = {}
    with ThreadPoolExecutor(max_workers=min(4, len(minutes))) as pool:
        for m, res in zip(minutes, pool.map(lambda m: analyse_minute(scored, m, s), minutes)):
            if res is not None:
                out[m] = res
    return out


def latest_verdicts(s: Settings, since: float) -> dict[tuple[str, float], dict]:
    """Stored OK verdicts keyed by (service, minute), for annotating later minutes of an incident."""
    with connect(s.db_path) as conn:
        rows = conn.execute("SELECT minute, verdict, model FROM ai_runs WHERE status='ok' AND minute >= ?",
                            (since,)).fetchall()
    out = {}
    for r in rows:
        v = json.loads(r["verdict"] or "{}")
        for svc, sv in (v.get("services") or {}).items():
            sv = dict(sv, model=r["model"])
            out[(svc, r["minute"])] = sv
    return out
