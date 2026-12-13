import json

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
        inbox = conn.execute("SELECT COUNT(*) FROM webhook_inbox").fetchone()[0]
    assert [first["status"], repeat["status"], escalate["status"], repeat_crit["status"],
            other_service["status"], later["status"]] == \
        ["delivered", "suppressed", "delivered", "suppressed", "delivered", "delivered"]
    assert inbox == 4


def test_payload_shape(settings):
    p = alerts.build_payload(_anom(1797148800, "critical"), settings)
    assert p["event"] == "observer.anomaly.detected" and p["severity"] == "critical"
    assert p["window_start"].startswith("2026-12-13T") and p["metrics"]["error_rate"] == 0.3
    json.dumps(p)  # serialisable


def test_unreachable_webhook_is_recorded_as_failed(settings, monkeypatch):
    monkeypatch.setenv("WEBHOOK_URL", "http://127.0.0.1:9/nope")
    monkeypatch.setenv("WEBHOOK_RETRIES", "2")
    monkeypatch.setenv("WEBHOOK_TIMEOUT", "0.5")
    s = get_settings()
    with connect(s.db_path) as conn:
        res = alerts.dispatch(conn, _anom(5000), s)
        row = conn.execute("SELECT status, attempts, error FROM alerts").fetchone()
    assert res["status"] == "failed" and row["attempts"] == 2 and row["error"]
