"""AI layer tests. The OpenRouter call is mocked: CI has no key and no network to openrouter.ai."""
import json
import time

import pytest

from app import ai, pipeline
from app.config import get_settings
from app.db import connect
from app.simulator import Incident, generate

MINUTES = 120


@pytest.fixture()
def world(settings, monkeypatch):
    """Two hours of traffic ending now, with a 38% error incident on payments 20 minutes ago."""
    monkeypatch.setenv("OPENROUTER_API_KEY", "test-key")
    monkeypatch.setenv("OBSERVER_DECISION_MODE", "hybrid")  # exercise the full decision logic
    ai.reset_state()
    end = (time.time() // 60) * 60
    start = end - MINUTES * 60
    inc = [Incident("payments", MINUTES - 20, 5, error_rate=0.38, message="db pool exhausted after 3000ms",
                    label="payments errors")]
    pipeline.ingest_lines(generate(start, end, inc, seed=5), settings)
    return {"s": get_settings(), "start": start, "end": end, "incident_minute": start + (MINUTES - 20) * 60}


class FakeLLM:
    """Replaces ai._call_llm. `decide(service, evidence_row)` -> verdict dict or None (omit service)."""

    def __init__(self, decide=None, fail=None, raw=None, cost=0.01):
        self.decide, self.fail, self.raw, self.cost = decide, fail, raw, cost
        self.calls = []

    def __call__(self, evidence, s):
        self.calls.append(evidence)
        if self.fail:
            raise ai.AIUnavailable(self.fail)
        if self.raw is not None:
            return self.raw, {"cost": self.cost, "model": s.ai_model}
        out = []
        for e in evidence["services"]:
            v = self.decide(e["service"], e) if self.decide else None
            if v is not None:
                out.append(v)
        return json.dumps({"summary": "test", "services": out}), {"cost": self.cost, "prompt_tokens": 1000,
                                                                   "completion_tokens": 200, "model": s.ai_model}


def verdict(service, anomalous, severity="warning", confidence=0.95, category="dependency_failure",
            cause="DB connection pool exhausted", correlated=()):
    return {"service": service, "anomalous": anomalous, "severity": severity if anomalous else "none",
            "confidence": confidence, "category": category, "probable_cause": cause,
            "evidence": ["error_rate 0.38 vs baseline 0.01"], "correlated_services": list(correlated)}


def _rule_flags_payments(svc, e):
    return verdict(svc, bool(e["rule_findings"]["reasons"]), "critical") if svc == "payments" else verdict(svc, False)


def _payments_anoms(s):
    with connect(s.db_path) as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM anomalies WHERE service='payments' ORDER BY bucket_start")]


# ----------------------------------------------------------------------- basics
def test_template_masks_variable_parts():
    t = ai.template("timeout after 3000ms calling 10.0.0.12:5432 req 7f9c1e2a-1b2c-4d5e-8f90-123456789abc id 99")
    assert t == "timeout after <n>ms calling <ip> req <uuid> id <n>"


def test_no_key_means_rules_only(settings, monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    end = (time.time() // 60) * 60
    pipeline.ingest_lines(generate(end - 7200, end, [Incident("payments", 100, 5, error_rate=0.38)], seed=5), settings)
    fake = FakeLLM(decide=_rule_flags_payments)
    monkeypatch.setattr(ai, "_call_llm", fake)
    res = pipeline.run_detection(get_settings())
    assert not fake.calls and res["ai"]["enabled"] is False
    assert res["new_anomalies"] and all(a["source"] == "rules" for a in res["new_anomalies"])
    assert ai.status(get_settings())["mode"] == "disabled"


def test_evidence_is_compact_and_covers_all_services(world):
    s = world["s"]
    scored = pipeline.scored_buckets(s)
    with connect(s.db_path) as conn:
        ev = ai.build_evidence(scored, world["incident_minute"], s, conn)
    services = {e["service"] for e in ev["services"]}
    assert {"payments", "auth", "inventory"} <= services
    pay = next(e for e in ev["services"] if e["service"] == "payments")
    assert pay["rule_findings"]["reasons"] and len(pay["last_15m"]["rate"]) == 15
    assert any(t["t"] == "db pool exhausted after <n>ms" and t["new"] for t in pay["error_templates"])
    assert len(json.dumps(ev)) < 12_000  # ~3k tokens, independent of log volume


# ----------------------------------------------------------------------- hybrid decisions
def test_ai_confirms_rule_anomaly_and_enriches_alert(world, monkeypatch):
    fake = FakeLLM(decide=_rule_flags_payments)
    monkeypatch.setattr(ai, "_call_llm", fake)
    res = pipeline.run_detection(world["s"])
    assert fake.calls and world["incident_minute"] in res["ai"]["minutes_analysed"]
    pay = [a for a in res["new_anomalies"] if a["service"] == "payments"]
    assert pay and pay[0]["source"] == "both" and "DB connection pool exhausted" in pay[0]["explanation"]
    with connect(world["s"].db_path) as conn:
        body = json.loads(conn.execute("SELECT payload FROM webhook_inbox ORDER BY id LIMIT 1").fetchone()[0])
    assert body["source"] == "both" and body["ai"]["category"] == "dependency_failure"
    assert body["ai"]["probable_cause"] == "DB connection pool exhausted"


def test_same_minute_is_not_sent_to_ai_twice(world, monkeypatch):
    monkeypatch.setenv("OBSERVER_AI_MAX_CALLS_PER_RUN", "50")
    fake = FakeLLM(decide=_rule_flags_payments)
    monkeypatch.setattr(ai, "_call_llm", fake)
    pipeline.run_detection(get_settings())
    n = len(fake.calls)
    assert 1 <= n <= 6  # onsets of interesting stretches only, not every minute
    pipeline.run_detection(get_settings())
    assert len(fake.calls) == n


def test_ai_noise_mutes_warning_but_never_critical(world, monkeypatch):
    s = world["s"]
    scored = pipeline.scored_buckets(s)
    closed = scored[scored["bucket_start"] + 60 <= world["end"]]
    flagged = closed[closed["is_anomaly"]]
    m = float(flagged[flagged["service"] == "payments"]["bucket_start"].min())
    noise = {("payments", m): dict(verdict("payments", False, category="noise", confidence=0.95), model="x")}
    rows = pipeline.decide(closed, flagged, noise, s)
    pay = [(r, mute) for r, mute in rows if r["service"] == "payments" and r["bucket_start"] == m]
    assert pay
    row, mute = pay[0]
    assert (mute == "ai_noise") == (row["severity"] != "critical")
    # force the warning case
    flagged = flagged.copy()
    flagged.loc[(flagged["service"] == "payments") & (flagged["bucket_start"] == m), "severity"] = "warning"
    row, mute = next(x for x in pipeline.decide(closed, flagged, noise, s) if x[0]["service"] == "payments"
                     and x[0]["bucket_start"] == m)
    assert mute == "ai_noise" and row["source"] == "rules"
    flagged.loc[(flagged["service"] == "payments") & (flagged["bucket_start"] == m), "severity"] = "critical"
    row, mute = next(x for x in pipeline.decide(closed, flagged, noise, s) if x[0]["service"] == "payments"
                     and x[0]["bucket_start"] == m)
    assert mute is None


def test_ai_only_detection_needs_confidence(world, monkeypatch):
    s = world["s"]
    scored = pipeline.scored_buckets(s)
    closed = scored[scored["bucket_start"] + 60 <= world["end"]]
    flagged = closed.iloc[0:0]  # pretend rules saw nothing
    m = world["incident_minute"]
    hi = {("payments", m): verdict("payments", True, "warning", 0.8)}
    lo = {("payments", m): verdict("payments", True, "warning", 0.5)}
    got = pipeline.decide(closed, flagged, hi, s)
    assert len(got) == 1 and got[0][0]["source"] == "ai" and got[0][0]["reasons"] == "ai_detected"
    assert pipeline.decide(closed, flagged, lo, s) == []
    monkeypatch.setenv("OBSERVER_DECISION_MODE", "rules_first")
    assert pipeline.decide(closed, flagged, hi, get_settings()) == []


def test_ai_first_mutes_rule_hits_the_ai_rejects(world, monkeypatch):
    monkeypatch.setenv("OBSERVER_DECISION_MODE", "ai_first")
    s = get_settings()
    scored = pipeline.scored_buckets(s)
    closed = scored[scored["bucket_start"] + 60 <= world["end"]]
    flagged = closed[closed["is_anomaly"]].copy()
    flagged["severity"] = "warning"
    m = float(flagged[flagged["service"] == "payments"]["bucket_start"].min())
    rejects = {("payments", m): verdict("payments", False, category="other", confidence=0.6)}
    row, mute = next(x for x in pipeline.decide(closed, flagged, rejects, s)
                     if x[0]["service"] == "payments" and x[0]["bucket_start"] == m)
    assert mute == "ai_noise"
    monkeypatch.setenv("OBSERVER_DECISION_MODE", "hybrid")  # hybrid needs category=noise and >=0.9
    row, mute = next(x for x in pipeline.decide(closed, flagged, rejects, get_settings())
                     if x[0]["service"] == "payments" and x[0]["bucket_start"] == m)
    assert mute is None


# ----------------------------------------------------------------------- guardrails
def test_validation_drops_hallucinations_and_unsupported_claims(world):
    s = world["s"]
    scored = pipeline.scored_buckets(s)
    with connect(s.db_path) as conn:
        ev = ai.build_evidence(scored, world["incident_minute"], s, conn)
    quiet = next(e["service"] for e in ev["services"] if not e["rule_findings"]["reasons"]
                 and all((e["rule_findings"].get(k) or 0) < 2 for k in ("error_z", "latency_z"))
                 and abs(e["rule_findings"].get("rate_z") or 0) < 3
                 and not any(t["new"] for t in e["error_templates"]))
    raw = {"summary": "x", "services": [
        verdict("billing-ghost", True, "critical"),                       # not in the data
        verdict(quiet, True, "critical", 0.99),                           # healthy service flagged
        verdict("payments", True, "critical", 7.0, category="made_up", correlated=["ghost", quiet]),
    ]}
    ok, notes = ai.validate(raw, ev, s)
    assert "billing-ghost" not in ok and any("unknown service" in n for n in notes)
    assert ok[quiet]["anomalous"] is False and ok[quiet]["severity"] == "none"
    assert ok["payments"]["confidence"] == 1.0 and ok["payments"]["category"] == "other"
    assert ok["payments"]["correlated_services"] == [quiet]


@pytest.mark.parametrize("fake", [FakeLLM(fail="ReadTimeout: timed out"), FakeLLM(raw="sorry, I can't"),
                                  FakeLLM(raw='{"services": "nope"}')])
def test_ai_failure_falls_back_to_rules(world, monkeypatch, fake):
    monkeypatch.setattr(ai, "_call_llm", fake)
    res = pipeline.run_detection(world["s"])
    assert fake.calls and res["ai"]["minutes_analysed"] == []
    pay = [a for a in res["new_anomalies"] if a["service"] == "payments"]
    assert pay and all(a["source"] == "rules" for a in pay)
    st = ai.status(world["s"])
    assert st["last"]["status"] == "error"


def test_circuit_breaker_opens_after_repeated_failures(world, monkeypatch):
    fake = FakeLLM(fail="HTTP 503")
    monkeypatch.setattr(ai, "_call_llm", fake)
    s = world["s"]
    scored = pipeline.scored_buckets(s)
    for i in range(s.ai_breaker_threshold):
        assert ai.analyse_minute(scored, world["incident_minute"] + 60 * i, s) is None
    assert ai.status(s)["mode"] == "circuit_open"
    n = len(fake.calls)
    assert ai.analyse_minute(scored, world["incident_minute"] + 600, s) is None
    assert len(fake.calls) == n  # no call while open


def test_daily_budget_stops_calls(world, monkeypatch):
    monkeypatch.setenv("OBSERVER_AI_DAILY_BUDGET_USD", "0.015")
    s = get_settings()
    fake = FakeLLM(decide=_rule_flags_payments, cost=0.01)
    monkeypatch.setattr(ai, "_call_llm", fake)
    scored = pipeline.scored_buckets(s)
    assert ai.analyse_minute(scored, world["incident_minute"], s) is not None
    assert ai.analyse_minute(scored, world["incident_minute"] + 60, s) is not None   # $0.01 < $0.015
    assert ai.analyse_minute(scored, world["incident_minute"] + 120, s) is None      # $0.02 >= budget
    assert len(fake.calls) == 2 and ai.status(s)["mode"] == "budget_exceeded"


def test_ai_status_endpoint(client, monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    r = client.get("/ai/status").json()
    assert r["mode"] == "disabled" and r["decision_mode"] == "rules_first"
    assert client.get("/ai/runs").json() == []


def test_rules_first_default_never_lets_ai_raise_or_mute(world, monkeypatch):
    monkeypatch.delenv("OBSERVER_DECISION_MODE", raising=False)
    s = get_settings()
    assert s.ai_decision_mode == "rules_first"
    fake = FakeLLM(decide=lambda svc, e: verdict(svc, svc != "payments", "warning", 0.99, category="noise"
                                                 if svc == "payments" else "other"))
    monkeypatch.setattr(ai, "_call_llm", fake)
    res = pipeline.run_detection(s)
    assert fake.calls
    assert all(a["source"] == "rules" for a in res["new_anomalies"])   # no AI-only anomalies
    assert all(a["status"] != "suppressed" or a["error"] == "cooldown" for a in res["alerts"])  # no AI mutes
