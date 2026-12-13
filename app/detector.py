"""Anomaly detection.

Two complementary layers run per service on fixed time buckets (default 1 minute):

1. **Anomaly-aware rolling z-score + binomial significance** (explainable, the primary signal)
   For each bucket we compare the error rate and the p95 latency with a baseline built from the
   previous `window` buckets *that were not themselves anomalous*. Excluding anomalous buckets
   stops a long incident from "teaching" the baseline that 40% errors is normal, which is the
   classic failure of a naive rolling mean.
   A z-score alone ignores sample size: 3 errors out of 30 requests is a "10% error rate" with a
   huge z, yet it happens by chance all the time. So an error spike must ALSO be statistically
   significant under a binomial model: P(X >= errors | n=requests, p=baseline rate) < alpha.

2. **IsolationForest** (unsupervised ML, the secondary signal)
   Fitted per service on [error_rate, p95_latency, log(volume)]. It catches combinations that
   are odd together (e.g. traffic collapsing while latency creeps up) even when no single metric
   crosses its z threshold. On its own it is noisy, so it only raises an anomaly when at least
   one metric is also moderately elevated (z >= 2) and above its absolute floor.

Absolute floors (minimum requests, minimum error rate, minimum latency) prevent statistically
"significant" but operationally meaningless alerts, e.g. 1 error out of 2 requests.
"""
from __future__ import annotations

from collections import deque
from typing import Optional

import numpy as np
import pandas as pd
from scipy.stats import binom

from .config import Settings
from .rollups import densify

BUCKET_COLUMNS = ["service", "bucket_start", "requests", "errors", "error_rate", "p95_latency_ms"]


def bucketize(logs: pd.DataFrame, bucket_seconds: int = 60) -> pd.DataFrame:
    """Aggregate raw log rows (ts, service, is_error, latency_ms) into dense per-service buckets.

    Production detection reads pre-aggregated rollups (app/rollups.py); this exact raw-log path
    is kept for tests and offline analysis."""
    if logs.empty:
        return pd.DataFrame(columns=BUCKET_COLUMNS)
    df = logs.copy()
    df["bucket_start"] = (df["ts"] // bucket_seconds) * bucket_seconds
    g = df.groupby(["service", "bucket_start"])
    agg = pd.DataFrame({
        "requests": g.size(),
        "errors": g["is_error"].sum(),
        "p95_latency_ms": g["latency_ms"].quantile(0.95),
    }).reset_index()
    return densify(agg, bucket_seconds)


def _zscore(value: float, history: deque, min_periods: int, min_std: float) -> Optional[float]:
    if value is None or np.isnan(value) or len(history) < min_periods:
        return None
    arr = np.fromiter(history, dtype=float)
    std = max(float(arr.std(ddof=1)) if len(arr) > 1 else 0.0, min_std)
    return (value - float(arr.mean())) / std


def _baseline(history: deque) -> Optional[float]:
    return float(np.mean(history)) if history else None


_IFOREST_CACHE: dict = {}   # (db_path, service) -> (fitted_at_bucket, model, median, iqr)
IFOREST_REFIT_SECONDS = 15 * 60


def _iforest_features(part: pd.DataFrame) -> np.ndarray:
    lat = part["p95_latency_ms"].to_numpy(dtype=float)
    lat = np.where(np.isnan(lat), np.nanmedian(lat) if not np.all(np.isnan(lat)) else 0.0, lat)
    return np.column_stack([
        part["error_rate"].to_numpy(dtype=float),
        lat,
        np.log1p(part["requests"].to_numpy(dtype=float)),
    ])


def _iforest_scores(part: pd.DataFrame, s: Settings) -> tuple[np.ndarray, np.ndarray]:
    """Return (score, flag) arrays aligned with `part`. Score: higher = more anomalous.

    The model is cached per service and refitted at most every 15 minutes of log time: fitting is
    ~85% of a detection run's cost, scoring new minutes with an existing model is cheap."""
    n = len(part)
    score = np.full(n, np.nan)
    flag = np.zeros(n, dtype=bool)
    active = (part["requests"] >= s.min_requests).to_numpy()
    if active.sum() < s.iforest_min_buckets:
        return score, flag
    from sklearn.ensemble import IsolationForest  # imported lazily: keeps API startup fast

    X = _iforest_features(part)[active]
    key = (s.db_path, str(part["service"].iloc[0]))
    latest = float(part["bucket_start"].max())
    cached = _IFOREST_CACHE.get(key)
    if cached is None or latest - cached[0] >= IFOREST_REFIT_SECONDS or latest < cached[0]:
        med = np.median(X, axis=0)
        iqr = np.subtract(*np.percentile(X, [75, 25], axis=0))
        iqr = np.where(iqr > 0, iqr, 1.0)
        model = IsolationForest(n_estimators=100, contamination=s.iforest_contamination, random_state=42)
        model.fit((X - med) / iqr)
        cached = (latest, model, med, iqr)
        _IFOREST_CACHE[key] = cached
    _, model, med, iqr = cached
    Xs = (X - med) / iqr
    raw = model.score_samples(Xs)
    score[active] = -raw
    flag[active] = raw < model.offset_
    return score, flag


def score_buckets(buckets: pd.DataFrame, s: Settings) -> pd.DataFrame:
    """Add detection columns to bucketized data."""
    if buckets.empty:
        cols = BUCKET_COLUMNS + ["error_z", "latency_z", "rate_z", "p_value", "baseline_error_rate",
                                 "baseline_p95_ms", "baseline_rate",
                                 "iforest_score", "iforest_flag", "is_anomaly", "reasons", "severity",
                                 "health"]
        return pd.DataFrame(columns=cols)

    results = []
    for _, part in buckets.groupby("service", sort=False):
        part = part.sort_values("bucket_start").reset_index(drop=True)
        if_score, if_flag = _iforest_scores(part, s)
        err_hist: deque = deque(maxlen=s.window)
        lat_hist: deque = deque(maxlen=s.window)
        rate_hist: deque = deque(maxlen=s.window)
        prev: deque = deque(maxlen=2)          # raw (requests, errors) of the previous 2 minutes
        rows = []
        for i, r in enumerate(part.itertuples(index=False)):
            enough = r.requests >= s.min_requests
            lat = float(r.p95_latency_ms) if pd.notna(r.p95_latency_ms) else np.nan
            base_err, base_lat = _baseline(err_hist), _baseline(lat_hist)
            base_rate = _baseline(rate_hist) if len(rate_hist) >= s.min_periods else None
            rz = _zscore(float(r.requests), rate_hist, s.min_periods, 1.0)
            ez = _zscore(r.error_rate, err_hist, s.min_periods, s.min_std_error_rate) if enough else None
            lz = _zscore(lat, lat_hist, s.min_periods, s.min_std_latency_ms) if enough else None

            reasons = []
            p_value = None
            if ez is not None and base_err is not None:
                p0 = max(base_err, s.min_baseline_error_rate)
                p_value = float(binom.sf(r.errors - 1, r.requests, p0))
            err_spike = (ez is not None and ez >= s.z_threshold and r.error_rate >= s.min_error_rate
                         and p_value is not None and p_value < s.binom_alpha)
            lat_spike = (lz is not None and lz >= s.z_threshold and not np.isnan(lat)
                         and lat >= s.min_latency_ms)
            if err_spike:
                reasons.append("error_rate_spike")
            elif base_err is not None and len(err_hist) >= s.min_periods and r.requests > 0 \
                    and r.error_rate >= s.min_error_rate and len(prev) == 2:
                # Low-traffic services: one minute rarely has enough requests to be significant,
                # so also test the last 3 minutes together (still requiring errors *now*).
                w_req = r.requests + sum(p[0] for p in prev)
                w_err = r.errors + sum(p[1] for p in prev)
                w_rate = w_err / w_req if w_req else 0.0
                wz = _zscore(w_rate, err_hist, s.min_periods, s.min_std_error_rate)
                wp = float(binom.sf(w_err - 1, w_req, max(base_err, s.min_baseline_error_rate)))
                if (w_req >= s.min_requests and wz is not None and wz >= s.z_threshold
                        and w_rate >= s.min_error_rate and wp < s.binom_alpha):
                    reasons.append("error_rate_spike_3m")
                    ez, p_value = wz, wp
            if lat_spike:
                reasons.append("latency_spike")
            traffic_drop = (base_rate is not None and base_rate >= s.min_baseline_rate
                            and r.requests <= s.traffic_drop_ratio * base_rate)
            traffic_surge = (base_rate is not None and base_rate >= s.min_baseline_rate
                             and r.requests >= s.traffic_surge_factor * base_rate)
            if traffic_drop:
                reasons.append("traffic_drop")
            if traffic_surge:
                reasons.append("traffic_surge")
            if if_flag[i] and not reasons:
                corroborated = ((ez is not None and ez >= 2 and r.error_rate >= s.min_error_rate
                                 and p_value is not None and p_value < s.binom_alpha) or
                                (lz is not None and lz >= 2 and lat >= s.min_latency_ms))
                if corroborated:
                    reasons.append("isolation_forest")
            elif if_flag[i]:
                reasons.append("isolation_forest")

            is_anom = bool(reasons)
            severity = None
            if is_anom:
                critical = ((any(x.startswith("error_rate") for x in reasons)
                             and r.error_rate >= s.critical_error_rate) or
                            (lat_spike and base_lat is not None and lat >= s.critical_latency_factor * base_lat) or
                            (traffic_drop and r.requests <= 0.1 * base_rate))
                severity = "critical" if critical else "warning"

            # Health score 0-100: error rate dominates, latency regression vs baseline penalises.
            health = None
            if r.requests > 0:
                lat_pen = 0.0
                if base_lat and not np.isnan(lat) and base_lat > 0:
                    lat_pen = min(30.0, max(0.0, (lat / base_lat - 1.0) * 15.0))
                health = max(0.0, 100.0 - min(70.0, r.error_rate * 200.0) - lat_pen)
            if traffic_drop:
                health = 0.0 if r.requests == 0 else min(health if health is not None else 40.0, 40.0)

            # Only learn from "normal" buckets so incidents don't poison the baseline.
            # Also skip "elevated but not yet significant" minutes, so a slow burn (several
            # moderately bad minutes in a row) can't drag the baseline up before it is caught.
            err_elevated = ez is not None and ez >= 2 and r.error_rate >= s.min_error_rate
            lat_elevated = lz is not None and lz >= 2 and not np.isnan(lat) and lat >= s.min_latency_ms
            if enough and not is_anom:
                if not err_elevated:
                    err_hist.append(r.error_rate)
                if not np.isnan(lat) and not lat_elevated:
                    lat_hist.append(lat)
            if not is_anom:
                rate_hist.append(float(r.requests))
            prev.append((int(r.requests), int(r.errors)))

            rows.append({
                "error_z": ez, "latency_z": lz, "rate_z": rz, "p_value": p_value,
                "baseline_error_rate": base_err, "baseline_p95_ms": base_lat, "baseline_rate": base_rate,
                "iforest_score": None if np.isnan(if_score[i]) else float(if_score[i]),
                "iforest_flag": bool(if_flag[i]),
                "is_anomaly": is_anom, "reasons": ",".join(reasons), "severity": severity,
                "health": health,
            })
        results.append(pd.concat([part, pd.DataFrame(rows)], axis=1))
    return pd.concat(results, ignore_index=True)


def explain(row: dict, top_errors: list[tuple[str, int]] | None = None) -> str:
    """Plain-English explanation of why a bucket was flagged (deterministic, no LLM needed)."""
    parts = []
    reasons = row.get("reasons", "").split(",") if row.get("reasons") else []
    svc = row["service"]
    if "traffic_drop" in reasons or "traffic_surge" in reasons:
        word = "dropped" if "traffic_drop" in reasons else "surged"
        parts.append(f"{svc} traffic {word} to {row['requests']} req/min against a baseline of "
                     f"{row.get('baseline_rate') or 0:.0f} req/min.")
    if "error_rate_spike_3m" in reasons:
        base = row.get("baseline_error_rate")
        parts.append(f"{svc} error rate is elevated over the last 3 minutes (this minute "
                     f"{row['error_rate']:.1%}, {row['errors']}/{row['requests']}) against a baseline of "
                     f"{(base or 0):.1%} (window z={row['error_z']:.1f}, binomial p={row.get('p_value') or 0:.1e}).")
    if "error_rate_spike" in reasons:
        base = row.get("baseline_error_rate")
        base_txt = f"{base:.1%}" if base is not None else "n/a"
        parts.append(f"{svc} error rate hit {row['error_rate']:.1%} ({row['errors']}/{row['requests']} "
                     f"requests) against a baseline of {base_txt} (z={row['error_z']:.1f}, "
                     f"binomial p={row.get('p_value') or 0:.1e}).")
    if "latency_spike" in reasons:
        base = row.get("baseline_p95_ms")
        base_txt = f"{base:.0f} ms" if base is not None else "n/a"
        parts.append(f"{svc} p95 latency rose to {row['p95_latency_ms']:.0f} ms against a baseline of "
                     f"{base_txt} (z={row['latency_z']:.1f}).")
    if "isolation_forest" in reasons and len(reasons) == 1:
        parts.append(f"IsolationForest flagged an unusual combination of error rate "
                     f"({row['error_rate']:.1%}), p95 latency and traffic volume ({row['requests']} req) for {svc}.")
    elif "isolation_forest" in reasons:
        parts.append("IsolationForest independently confirmed this bucket as an outlier.")
    if top_errors:
        tops = "; ".join(f"\"{m[:80]}\" x{c}" for m, c in top_errors[:3])
        parts.append(f"Top error messages: {tops}.")
    return " ".join(parts)
