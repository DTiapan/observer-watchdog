import numpy as np
import pandas as pd

from app.detector import bucketize, score_buckets
from app.simulator import Incident, generate
from app.parser import parse_lines

T0 = 1_797_120_000  # fixed epoch, minute aligned


def _buckets(rows):
    return pd.DataFrame(rows, columns=["service", "bucket_start", "requests", "errors", "error_rate",
                                       "p95_latency_ms"])


def _series(n=60, requests=100, base_errors=1, latency=100.0, overrides=None, seed=0):
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        req, err, lat = requests, int(rng.binomial(requests, base_errors / requests)), latency + rng.normal(0, 5)
        if overrides and i in overrides:
            err, lat = overrides[i].get("errors", err), overrides[i].get("latency", lat)
        rows.append(("svc", T0 + 60 * i, req, err, err / req, lat))
    return _buckets(rows)


def _from_logs(minutes, incidents, seed=3):
    lines = generate(T0, T0 + minutes * 60, incidents, seed=seed)
    recs, errs = parse_lines(lines, "api-gateway")
    assert not errs
    df = pd.DataFrame([{"ts": r.ts, "service": r.service, "is_error": int(r.is_error),
                        "latency_ms": r.latency_ms} for r in recs])
    return bucketize(df)


def test_bucketize_fills_gaps_with_zero_traffic():
    df = pd.DataFrame({"ts": [T0 + 1, T0 + 2, T0 + 181], "service": ["a"] * 3, "is_error": [0, 1, 0],
                       "latency_ms": [10.0, 20.0, 30.0]})
    b = bucketize(df)
    assert list(b["requests"]) == [2, 0, 0, 1]
    assert b.iloc[0]["error_rate"] == 0.5 and b.iloc[1]["error_rate"] == 0.0


def test_error_spike_is_flagged_as_critical(settings):
    out = score_buckets(_series(overrides={45: {"errors": 40}}), settings)
    row = out.iloc[45]
    assert row["is_anomaly"] and "error_rate_spike" in row["reasons"] and row["severity"] == "critical"
    assert out["is_anomaly"].sum() == 1


def test_small_sample_blip_is_not_flagged(settings):
    """3 errors out of 30 requests is a 10% rate and a big z-score, but not statistically significant."""
    df = _series(requests=30, base_errors=0.3, overrides={45: {"errors": 3}})
    out = score_buckets(df, settings)
    assert not out.iloc[45]["is_anomaly"]
    assert out.iloc[45]["error_z"] > settings.z_threshold  # z alone would have fired


def test_long_incident_does_not_poison_baseline(settings):
    """Every minute of a 20-minute outage must stay flagged; a naive rolling mean would stop at ~half."""
    out = score_buckets(_series(n=80, overrides={i: {"errors": 30} for i in range(40, 60)}), settings)
    assert out.iloc[40:60]["is_anomaly"].all()
    assert not out.iloc[60:]["is_anomaly"].any()  # recovers cleanly afterwards


def test_latency_spike(settings):
    out = score_buckets(_series(overrides={50: {"latency": 900.0}}), settings)
    assert "latency_spike" in out.iloc[50]["reasons"]


def test_needs_warmup_before_scoring(settings):
    out = score_buckets(_series(overrides={3: {"errors": 60}}), settings)
    assert not out.iloc[3]["is_anomaly"]  # fewer than min_periods buckets of history


def test_no_false_positives_on_clean_traffic(settings):
    out = score_buckets(_from_logs(240, []), settings)
    assert out["is_anomaly"].sum() == 0


def test_injected_incidents_are_all_detected_and_nothing_else(settings):
    incidents = [
        Incident("payments", 120, 8, error_rate=0.35, message="DB pool exhausted"),
        Incident("auth", 60, 6, latency_multiplier=7.0),
        Incident("inventory", 170, 5, error_rate=0.15),
    ]
    out = score_buckets(_from_logs(200, incidents), settings)
    flagged = out[out["is_anomaly"]]
    for inc in incidents:
        start = T0 + inc.start_offset_min * 60
        end = start + inc.duration_min * 60
        hit = flagged[(flagged.service == inc.service) & (flagged.bucket_start >= start) &
                      (flagged.bucket_start < end)]
        assert len(hit) >= inc.duration_min / 2, f"{inc.service} incident under-detected"
    # anything flagged must sit inside an incident window (allowing 1 bucket of edge slop)
    for r in flagged.itertuples():
        assert any(r.service == i.service and
                   T0 + (i.start_offset_min - 1) * 60 <= r.bucket_start < T0 + (i.start_offset_min + i.duration_min + 1) * 60
                   for i in incidents), f"false positive {r.service} @ {r.bucket_start}"


def test_generator_slices_share_one_incident_timeline():
    inc = [Incident("payments", 10, 5, error_rate=1.0)]
    whole = generate(T0, T0 + 1200, inc, seed=1)
    sliced = generate(T0 + 660, T0 + 720, inc, seed=2, origin_ts=T0)
    assert any('"payments"' in l and '"ERROR"' in l for l in sliced)
    assert whole  # sanity


def test_traffic_drop_and_surge(settings):
    rows = []
    for i in range(60):
        req = 100
        if i == 40:
            req = 5            # drop to 5% of baseline -> critical
        if i == 50:
            req = 400          # 4x surge -> warning
        rows.append(("svc", T0 + 60 * i, req, 1, 1 / req, 100.0))
    out = score_buckets(_buckets(rows), settings)
    assert "traffic_drop" in out.iloc[40]["reasons"] and out.iloc[40]["severity"] == "critical"
    assert "traffic_surge" in out.iloc[50]["reasons"] and out.iloc[50]["severity"] == "warning"
    assert out["is_anomaly"].sum() == 2


def test_low_traffic_service_caught_by_3_minute_window(settings):
    """30 req/min with 2 errors (6.7%) for 3 minutes: no single minute is significant
    (binomial p ~ 1e-2), the 3-minute window is (p ~ 1e-5)."""
    overrides = {50: {"errors": 2}, 51: {"errors": 2}, 52: {"errors": 2}}
    out = score_buckets(_series(n=60, requests=30, base_errors=0.15, overrides=overrides, seed=2), settings)
    assert not out.iloc[50]["is_anomaly"] and not out.iloc[51]["is_anomaly"]
    assert out.iloc[52]["is_anomaly"] and "error_rate_spike_3m" in out.iloc[52]["reasons"]
    assert not out.iloc[:50]["is_anomaly"].any()
