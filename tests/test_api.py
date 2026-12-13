import json

from app import alerts


def test_health_and_dashboard(client):
    assert client.get("/health").json()["status"] == "ok"
    r = client.get("/")
    assert r.status_code == 200 and "Observer" in r.text
    assert client.get("/static/vendor/chart.umd.js").status_code == 200


def test_ingest_json_and_plain_text(client):
    r = client.post("/ingest", json={"lines": [
        '{"timestamp":"2026-12-13T08:00:00Z","service":"a","level":"INFO","message":"ok"}',
        "garbage line"]})
    body = r.json()
    assert body["accepted"] == 1 and body["rejected"] == 1 and body["errors"][0]["line"] == 2
    r = client.post("/ingest?default_service=edge", content=(
        '10.0.0.1 - - [13/Dec/2026:08:00:00 +0000] "GET / HTTP/1.1" 200 5 "-" "x" 0.01\n'
        "2026-12-13T08:00:01Z ERROR [a] boom status=500"), headers={"content-type": "text/plain"})
    assert r.json()["accepted"] == 2
    assert client.get("/health").json()["logs"] == 3


def test_ingest_rejects_bad_json_body(client):
    r = client.post("/ingest", content="{bad", headers={"content-type": "application/json"})
    assert r.status_code == 422


def test_simulate_end_to_end_detects_and_alerts(client):
    r = client.post("/simulate", json={"minutes": 180, "incidents": True, "seed": 11}).json()
    det = r["detection"]
    flagged = {a["service"] for a in det["new_anomalies"]}
    assert {"payments", "auth", "inventory"} <= flagged
    delivered = [a for a in det["alerts"] if a["status"] == "delivered"]
    # one incident -> one alert (plus at most one escalation), never one per minute
    assert 3 <= len(delivered) <= 6
    assert len(client.get("/alerts").json()) == len(delivered)
    assert len(client.get("/webhook/inbox").json()) == len(delivered)
    # idempotent: re-running detection doesn't re-alert
    again = client.post("/detect").json()
    assert again["new_anomalies"] == [] and again["alerts"] == []

    ts = client.get("/metrics/timeseries?service=payments&minutes=60").json()["buckets"]
    assert ts and all(b["service"] == "payments" for b in ts) and any(b["is_anomaly"] for b in ts)
    services = client.get("/services").json()
    assert {s["service"] for s in services} == {"api-gateway", "auth", "inventory", "payments"}


def test_webhook_sink_verifies_signature(client, settings):
    body = json.dumps({"event": "x"}).encode()
    bad = client.post("/webhook/sink", content=body, headers={"x-observer-signature": "sha256=nope"})
    assert bad.status_code == 401
    good = client.post("/webhook/sink", content=body,
                       headers={"x-observer-signature": alerts.sign(body, settings.webhook_secret)})
    assert good.status_code == 200
    assert client.get("/webhook/inbox").json()[0]["payload"] == {"event": "x"}
