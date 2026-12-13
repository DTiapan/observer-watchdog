"""Per-minute RED rollups: accuracy, idempotency, backfill, and that detection/reads never touch raw logs."""
import json
import time

import numpy as np
import pandas as pd
import pytest

from app import rollups
from app.db import connect, init_db
from app.pipeline import ingest_lines, purge_old_data, run_detection, scored_buckets
from app.simulator import Incident, default_incidents, generate


def test_histogram_p95_within_5_percent_of_nearest_rank():
    rng = np.random.default_rng(1)
    for _ in range(300):
        x = rng.lognormal(np.log(rng.uniform(5, 2000)), 0.4, size=rng.integers(20, 500))
        hist = {}
        for v in x:
            hist[rollups.bucket_index(v)] = hist.get(rollups.bucket_index(v), 0) + 1
        exact = np.quantile(x, 0.95, method="inverted_cdf")
        assert abs(rollups.quantile(hist, 0.95) - exact) / exact < 0.05


def _sample(minutes=120, incidents=(), seed=4):
    end = time.time() - 60
    return generate(end - minutes * 60, end, list(incidents), seed=seed)


def test_rollups_match_raw_logs_and_ignore_duplicates(settings):
    lines = _sample(30)
    ingest_lines(lines, settings, "gw")
    ingest_lines(lines[:500], settings, "gw")        # replayed duplicates must not double-count
    with connect(settings.db_path) as conn:
        raw = conn.execute("SELECT service, CAST(ts/60 AS INT)*60.0 m, COUNT(*) n, SUM(is_error) e "
                           "FROM logs GROUP BY service, m").fetchall()
        roll = {(r["service"], r["minute"]): (r["requests"], r["errors"])
                for r in conn.execute("SELECT * FROM metrics_minute")}
    assert len(raw) == len(roll)
    for r in raw:
        assert roll[(r["service"], r["m"])] == (r["n"], r["e"])


def test_backfill_builds_rollups_for_old_databases(settings):
    ingest_lines(_sample(20), settings, "gw")
    with connect(settings.db_path) as conn:
        before = conn.execute("SELECT SUM(requests) FROM metrics_minute").fetchone()[0]
        conn.execute("DELETE FROM metrics_minute")      # simulate a v0.2 database
    init_db(settings.db_path)                         # startup migration
    with connect(settings.db_path) as conn:
        assert conn.execute("SELECT SUM(requests) FROM metrics_minute").fetchone()[0] == before


def test_detection_reads_rollups_not_raw_logs(settings):
    ingest_lines(_sample(120, default_incidents(120)), settings, "gw")
    with connect(settings.db_path) as conn:
        conn.execute("DELETE FROM logs")                # raw logs gone: detection must still work
    det = run_detection(settings)
    assert {"payments", "auth"} <= {a["service"] for a in det["new_anomalies"]}


def test_detection_cost_is_flat_in_log_volume(settings, monkeypatch):
    """10x more traffic per minute = 10x more raw rows, but the same number of buckets to score."""
    from app.simulator import DEFAULT_SERVICES, ServiceProfile
    busy = [ServiceProfile(p.name, p.fmt, p.rpm * 10, p.error_rate, p.latency_ms, p.error_messages)
            for p in DEFAULT_SERVICES]
    end = time.time() - 60
    ingest_lines(generate(end - 3600, end, [], services=busy, seed=2), settings, "gw")
    df = scored_buckets(settings)
    assert len(df) <= 4 * 61                         # buckets, not rows


def test_silent_service_shows_up_as_traffic_drop(settings):
    """A service that stops logging must not just disappear from detection."""
    end = time.time() - 60
    lines = generate(end - 90 * 60, end, [Incident("inventory", 80, 20, traffic_multiplier=0.0)], seed=5)
    ingest_lines(lines, settings, "gw")
    det = run_detection(settings)
    drops = [a for a in det["new_anomalies"] if a["service"] == "inventory" and "traffic_drop" in a["reasons"]]
    # the first minute can be partial (incident starts mid-minute) -> warning; a full silent minute is critical
    assert drops and any(d["severity"] == "critical" for d in drops)


def test_reads_use_stored_anomalies_and_do_not_rescore(client, settings, monkeypatch):
    client.post("/simulate", json={"minutes": 120, "incidents": True, "seed": 11})
    import app.pipeline as pipeline_mod
    import app.detector as detector_mod

    def boom(*a, **k):
        raise AssertionError("read path must not run detection")
    monkeypatch.setattr(pipeline_mod, "score_buckets", boom)
    monkeypatch.setattr(detector_mod, "score_buckets", boom)
    ts = client.get("/metrics/timeseries?minutes=120").json()["buckets"]
    assert any(b["is_anomaly"] for b in ts) and all("requests" in b for b in ts)
    assert client.get("/services").status_code == 200


def test_retention_purges_old_rows(settings):
    ingest_lines(_sample(10), settings, "gw")
    future = time.time() + 31 * 86400
    res = purge_old_data(settings, now=future)
    assert res["logs"] > 0 and res["rollups"] > 0
