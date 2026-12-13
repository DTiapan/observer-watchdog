import json
import time

import httpx
import pytest

from app import alerts
from app.config import get_settings
from app.db import connect


def _anom(bucket, severity="warning", service="payments"):
    return {"id": None, "service": service, "bucket_start": bucket, "severity": severity,
            "reasons": "error_rate_spike", "requests": 100, "errors": 30, "error_rate": 0.3,
            "p95_latency_ms": 250.0, "error_z": 9.0, "latency_z": None, "iforest_score": None,
            "p_value": 1e-12, "explanation": "test"}


def test_signature_roundtrip():
    body = b'{"a":1}'
    sig = alerts.sign(body, "s3cret")
    assert alerts.verify(body, sig, "s3cret")
    assert not alerts.verify(body, sig, "other") and not alerts.verify(b'{"a":2}', sig, "s3cret")
    assert not alerts.verify(body, None, "s3cret")


def test_cooldown_suppresses_repeats_but_critical_escalates(settings):
    with connect(settings.db_path) as conn:
        first = alerts.dispatch(conn, _anom(1000), settings)
        repeat = alerts.dispatch(conn, _anom(1060), settings)
        escalate = alerts.dispatch(conn, _anom(1120, "critical"), settings)
        repeat_crit = alerts.dispatch(conn, _anom(1180, "critical"), settings)
        other_service = alerts.dispatch(conn, _anom(1180, service="auth"), settings)
        later = alerts.dispatch(conn, _anom(1180 + settings.alert_cooldown_seconds + 60), settings)
    assert [first["status"], repeat["status"], escalate["status"], repeat_crit["status"],
            other_service["status"], later["status"]] == \
        ["pending", "suppressed", "pending", "suppressed", "pending", "pending"]
    stats = alerts.deliver_due(settings)
    assert stats == {"delivered": 4, "retry_scheduled": 0, "dead": 0}
    with connect(settings.db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM webhook_inbox").fetchone()[0] == 4


def test_payload_shape(settings):
    p = alerts.build_payload(_anom(1797148800, "critical"), settings)
    assert p["event"] == "observer.anomaly.detected" and p["severity"] == "critical"
    assert p["window_start"].startswith("2026-12-13T") and p["metrics"]["error_rate"] == 0.3
    json.dumps(p)  # serialisable


# ------------------------------------------------------------------ outbox + retries
class FakeReceiver:
    """Stands in for httpx.post: returns scripted responses and records every call."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def __call__(self, url, content=None, headers=None, timeout=None):
        self.calls.append({"headers": headers, "body": content})
        step = self.script.pop(0) if self.script else 200
        if isinstance(step, Exception):
            raise step
        status, hdrs = (step, {}) if isinstance(step, int) else step
        return httpx.Response(status, headers=hdrs, request=httpx.Request("POST", url))


@pytest.fixture()
def http_settings(settings, monkeypatch):
    monkeypatch.setenv("WEBHOOK_URL", "http://receiver.test/hook")
    return get_settings()


def _enqueue(s, bucket=1000, severity="critical"):
    with connect(s.db_path) as conn:
        return alerts.dispatch(conn, _anom(bucket, severity), s)["alert_id"]


def _row(s, alert_id):
    with connect(s.db_path) as conn:
        return dict(conn.execute("SELECT * FROM alerts WHERE id=?", (alert_id,)).fetchone())


def test_receiver_down_then_up_is_delivered_on_retry(http_settings, monkeypatch):
    fake = FakeReceiver([httpx.ConnectError("refused"), 503, 200])
    monkeypatch.setattr(alerts.httpx, "post", fake)
    aid = _enqueue(http_settings)
    t = time.time()
    assert alerts.deliver_due(http_settings, now=t)["retry_scheduled"] == 1
    r = _row(http_settings, aid)
    assert r["status"] == "pending" and r["attempts"] == 1 and r["next_attempt_at"] >= t + 29
    assert alerts.deliver_due(http_settings, now=t + 10)["retry_scheduled"] == 0   # not due yet
    alerts.deliver_due(http_settings, now=t + 31)                                  # retry 1 -> 503
    alerts.deliver_due(http_settings, now=t + 31 + 121)                            # retry 2 -> 200
    r = _row(http_settings, aid)
    assert r["status"] == "delivered" and r["attempts"] == 3 and r["delivered_at"]
    # the same alert id and a valid signature on every attempt (receiver can dedupe)
    ids = {c["headers"]["X-Observer-Alert-Id"] for c in fake.calls}
    assert len(ids) == 1 and [c["headers"]["X-Observer-Attempt"] for c in fake.calls] == ["1", "2", "3"]
    assert all(alerts.verify(c["body"], c["headers"]["X-Observer-Signature"], http_settings.webhook_secret)
               for c in fake.calls)


def test_max_three_retries_then_dead(http_settings, monkeypatch):
    fake = FakeReceiver([500] * 10)
    monkeypatch.setattr(alerts.httpx, "post", fake)
    aid = _enqueue(http_settings)
    t = time.time()
    for k in range(6):
        alerts.deliver_due(http_settings, now=t + k * 10_000)
    r = _row(http_settings, aid)
    assert len(fake.calls) == 4                       # 1 initial attempt + 3 retries, never more
    assert r["status"] == "dead" and r["attempts"] == 4 and r["error"] == "HTTP 500"


def test_client_error_is_dead_immediately(http_settings, monkeypatch):
    fake = FakeReceiver([404])
    monkeypatch.setattr(alerts.httpx, "post", fake)
    aid = _enqueue(http_settings)
    assert alerts.deliver_due(http_settings)["dead"] == 1
    assert len(fake.calls) == 1 and _row(http_settings, aid)["status"] == "dead"


def test_429_honours_retry_after(http_settings, monkeypatch):
    monkeypatch.setattr(alerts.httpx, "post", FakeReceiver([(429, {"Retry-After": "300"})]))
    aid = _enqueue(http_settings)
    t = time.time()
    alerts.deliver_due(http_settings, now=t)
    assert _row(http_settings, aid)["next_attempt_at"] >= t + 299   # longer than the 30 s backoff


def test_dead_alert_can_be_replayed_and_does_not_block_cooldown(http_settings, monkeypatch):
    monkeypatch.setattr(alerts.httpx, "post", FakeReceiver([404, 200]))
    aid = _enqueue(http_settings, bucket=1000)
    alerts.deliver_due(http_settings)
    assert _row(http_settings, aid)["status"] == "dead"
    # same incident, next minute: a dead alert doesn't count for cooldown, so a fresh alert is queued
    with connect(http_settings.db_path) as conn:
        assert alerts.dispatch(conn, _anom(1060, "critical"), http_settings)["status"] == "pending"
    assert alerts.requeue(http_settings, aid) is True
    assert alerts.requeue(http_settings, aid) is False             # only dead alerts can be replayed
    alerts.deliver_due(http_settings)
    assert _row(http_settings, aid)["status"] == "delivered"


def test_anomaly_and_alert_are_atomic(settings, monkeypatch):
    """If enqueuing the alert fails, the anomaly is rolled back too, so the next run retries both."""
    from app import pipeline
    from app.pipeline import ingest_lines, run_detection
    from app.simulator import default_incidents, generate
    end = time.time() - 60
    ingest_lines(generate(end - 7200, end, default_incidents(120), seed=3), settings, "gw")
    real = alerts.dispatch

    def broken(*a, **k):
        raise RuntimeError("disk full")
    monkeypatch.setattr(pipeline.alerts, "dispatch", broken)
    with pytest.raises(RuntimeError):
        run_detection(settings)
    with connect(settings.db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM anomalies").fetchone()[0] == 0
    monkeypatch.setattr(pipeline.alerts, "dispatch", real)
    det = run_detection(settings)
    assert det["new_anomalies"] and any(a["status"] == "delivered" for a in det["alerts"])


def test_detection_never_blocks_on_a_down_receiver(http_settings, monkeypatch):
    monkeypatch.setattr(alerts.httpx, "post", FakeReceiver([httpx.ConnectError("refused")] * 50))
    from app.pipeline import ingest_lines, run_detection
    from app.simulator import default_incidents, generate
    end = time.time() - 60
    ingest_lines(generate(end - 7200, end, default_incidents(120), seed=3), http_settings, "gw")
    t = time.time()
    det = run_detection(http_settings)
    assert time.time() - t < 5                        # no sleeping between retries inside detection
    assert {a["status"] for a in det["alerts"]} <= {"pending", "suppressed"}
