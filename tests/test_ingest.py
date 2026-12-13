"""Ingestion API contract: positive, negative and limit cases."""
import json
import sqlite3
import time
from datetime import datetime, timezone

import pytest


def iso(offset_s: float = -60) -> str:
    return datetime.fromtimestamp(time.time() + offset_s, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def ev(i: int = 0, **kw) -> dict:
    base = {"timestamp": iso(-120 + i * 0.001), "service": "payments", "level": "INFO",
            "status": 200, "latency_ms": 42.0, "message": f"ok {i}"}
    base.update(kw)
    return base


def post(client, payload=None, *, raw=None, ctype="application/json", params=""):
    body = raw if raw is not None else json.dumps(payload)
    return client.post(f"/ingest?detect=off{params}", content=body, headers={"content-type": ctype})


def logs_count(client):
    return client.get("/health").json()["logs"]


# ------------------------------------------------------------------ positive
def test_valid_batch_is_accepted(client):
    r = post(client, {"events": [ev(i) for i in range(5)]})
    assert r.status_code == 200
    b = r.json()
    assert (b["received"], b["accepted"], b["duplicates"], b["rejected"]) == (5, 5, 0, 0)
    assert b["request_id"] and b["detection"] == "skipped"
    assert logs_count(client) == 5


@pytest.mark.parametrize("ts", [time.time() - 60, (time.time() - 60) * 1e3, (time.time() - 60) * 1e6,
                                (time.time() - 60) * 1e9, str(int(time.time() - 60)),
                                "2026-12-13 08:00:00", "2026-12-13T08:00:00.123+05:30"])
def test_timestamp_formats(client, ts, monkeypatch):
    monkeypatch.setenv("OBSERVER_MAX_EVENT_AGE_SECONDS", "0")  # fixed dates in the list: disable the age check
    r = post(client, {"events": [{"timestamp": ts, "message": "x"}]})
    assert r.status_code == 200 and r.json()["accepted"] == 1


def test_alternate_field_names_and_default_service(client):
    r = post(client, {"events": [{"ts": iso(), "severity": "err", "status_code": "503", "duration": 0.25,
                                  "msg": "boom"}], "default_service": "edge"})
    assert r.json()["accepted"] == 1
    a = client.get("/metrics/timeseries?minutes=10").json()["buckets"]
    assert a[0]["service"] == "edge" and a[0]["errors"] == 1


def test_ndjson_and_plain_text_mixed_formats(client):
    t = datetime.now(timezone.utc).strftime("%d/%b/%Y:%H:%M:%S +0000")
    body = "\n".join([
        json.dumps(ev(1)),
        f"{iso()} ERROR [auth] token expired status=500 latency_ms=12",
        f'10.0.0.1 - - [{t}] "GET / HTTP/1.1" 502 5 "-" "x" 0.01',
        "", "   ",                                  # blank lines are ignored, not errors
    ])
    for ctype in ("application/x-ndjson", "text/plain"):
        r = post(client, raw=body, ctype=ctype, params="&default_service=gateway")
        assert r.status_code == 200
    assert logs_count(client) == 3  # the second post was all duplicates


def test_replaying_a_batch_is_idempotent(client):
    batch = {"events": [ev(i) for i in range(10)]}
    first, again = post(client, batch).json(), post(client, batch).json()
    assert (first["accepted"], first["duplicates"]) == (10, 0)
    assert (again["accepted"], again["duplicates"]) == (0, 10)
    assert logs_count(client) == 10


def test_duplicates_inside_one_batch_and_key_order_does_not_matter(client):
    e = ev(1)
    reordered = dict(reversed(list(e.items())))
    b = post(client, {"events": [e, e, reordered]}).json()
    assert (b["accepted"], b["duplicates"]) == (1, 2)


def test_event_id_is_the_dedup_key_when_present(client):
    b = post(client, {"events": [ev(1, event_id="abc"), ev(2, event_id="abc"), ev(3, event_id="xyz")]}).json()
    assert (b["accepted"], b["duplicates"]) == (2, 1)


def test_identical_content_different_raw_lines_are_kept(client):
    """Two nginx requests in the same second with the same status/latency are still distinct."""
    t = datetime.now(timezone.utc).strftime("%d/%b/%Y:%H:%M:%S +0000")
    lines = [f'10.0.0.{i} - - [{t}] "GET / HTTP/1.1" 200 5 "-" "x" 0.010' for i in (1, 2)]
    b = post(client, {"lines": lines, "default_service": "gw"}).json()
    assert b["accepted"] == 2


def test_partial_success_reports_bad_events_by_index(client):
    r = post(client, {"events": [ev(1), {"message": "no ts"}, ev(2), "not an object"]})
    assert r.status_code == 200
    b = r.json()
    assert (b["accepted"], b["rejected"]) == (2, 2)
    assert [e["index"] for e in b["errors"]] == [1, 3]
    assert "missing timestamp" in b["errors"][0]["reason"]


def test_invalid_optional_fields_are_dropped_with_warnings(client):
    b = post(client, {"events": [ev(1, status="abc"), ev(2, latency_ms=-5), ev(3, status=999),
                                 ev(4, level=7), ev(5, message="x" * 5000)]}).json()
    assert b["accepted"] == 5 and b["warning_count"] == 5
    assert {w["index"] for w in b["warnings"]} == {0, 1, 2, 3, 4}


def test_detection_modes(client):
    batch = {"events": [ev(i) for i in range(3)]}
    r = client.post("/ingest?detect=sync", json=batch).json()
    assert isinstance(r["detection"], dict)
    r = client.post("/ingest", json={"events": [ev(i + 10) for i in range(3)]}).json()
    assert r["detection"] == "scheduled"
    r = client.post("/ingest?detect=async", json=batch).json()  # all duplicates -> nothing new to score
    assert r["detection"] == "skipped" and r["duplicates"] == 3


# ------------------------------------------------------------------ negative: request level
@pytest.mark.parametrize("raw,code", [("", 400), ("   \n ", 400), ("{bad json", 400),
                                      ("[1, 2]", 422), ('{"events": []}', 422), ('{"events": {}}', 422),
                                      ('{"foo": 1}', 422), ('{"events": [], "lines": []}', 422),
                                      ('{"events": [{}], "default_service": ""}', 422)])
def test_bad_request_bodies(client, raw, code):
    r = post(client, raw=raw)
    assert r.status_code == code, r.text
    assert "detail" in r.json()
    assert logs_count(client) == 0


def test_non_utf8_body(client):
    r = client.post("/ingest", content=b'{"events": ["\xff\xfe"]}', headers={"content-type": "application/json"})
    assert r.status_code == 400 and "UTF-8" in r.json()["detail"]


def test_unsupported_content_type(client):
    r = post(client, raw="<xml/>", ctype="application/xml")
    assert r.status_code == 415


def test_all_events_invalid_is_422(client):
    r = post(client, {"events": [{"message": "no ts"}, {"timestamp": "yesterday"}]})
    assert r.status_code == 422
    assert r.json()["rejected"] == 2 and logs_count(client) == 0


# ------------------------------------------------------------------ negative: event level
@pytest.mark.parametrize("event,reason", [
    ({"message": "x"}, "missing timestamp"),
    ({"timestamp": "", "message": "x"}, "missing timestamp"),
    ({"timestamp": "not a date"}, "bad timestamp"),
    ({"timestamp": True}, "invalid type"),
    ({"timestamp": {"s": 1}}, "invalid type"),
    ({"timestamp": -5}, "bad timestamp"),
    ({"timestamp": "2099-01-01T00:00:00Z"}, "in the future"),
    ({"timestamp": "2020-01-01T00:00:00Z"}, "older than"),
    ({"timestamp": iso(), "service": "s" * 65}, "longer than 64"),
    ({"timestamp": iso(), "event_id": "i" * 200}, "event_id longer"),
    (None, "must be a JSON object"),
    (42, "must be a JSON object"),
    ([1], "must be a JSON object"),
])
def test_rejected_events(client, event, reason):
    b = post(client, {"events": [ev(0), event]}).json()
    assert b["accepted"] == 1 and b["rejected"] == 1
    assert reason in b["errors"][0]["reason"]


def test_small_clock_skew_is_tolerated(client):
    assert post(client, {"events": [ev(0, timestamp=iso(+60))]}).json()["accepted"] == 1


# ------------------------------------------------------------------ limits
def test_body_size_limit(client, monkeypatch):
    monkeypatch.setenv("OBSERVER_MAX_BODY_BYTES", "2000")
    r = post(client, {"events": [ev(i) for i in range(40)]})
    assert r.status_code == 413 and logs_count(client) == 0


def test_body_size_limit_without_content_length(client, monkeypatch):
    monkeypatch.setenv("OBSERVER_MAX_BODY_BYTES", "2000")
    chunks = (json.dumps({"events": [ev(i) for i in range(40)]})[j:j + 500].encode() for j in range(0, 8000, 500))
    r = client.post("/ingest", content=chunks, headers={"content-type": "application/json"})
    assert r.status_code == 413


def test_event_count_limit(client, monkeypatch):
    monkeypatch.setenv("OBSERVER_MAX_EVENTS", "10")
    r = post(client, {"events": [ev(i) for i in range(11)]})
    assert r.status_code == 413 and "limit of 10" in r.json()["detail"]
    assert post(client, {"events": [ev(i) for i in range(10)]}).status_code == 200


def test_storage_failure_returns_503_and_stores_nothing(client, monkeypatch):
    import app.ingest as ingest_mod

    def broken(_path):
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(ingest_mod, "connect", broken)
    r = post(client, {"events": [ev(1)]})
    assert r.status_code == 503 and r.headers["retry-after"] == "5"
