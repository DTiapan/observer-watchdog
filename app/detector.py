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

BUCKET_COLUMNS = ["service", "bucket_start", "requests", "errors", "error_rate", "p95_latency_ms"]


def bucketize(logs: pd.DataFrame, bucket_seconds: int = 60) -> pd.DataFrame:
    """Aggregate raw log rows (ts, service, is_error, latency_ms) into dense per-service buckets.

    Missing buckets inside a service's time range are filled with zero traffic so gaps are visible.
    """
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

    frames = []
    for service, part in agg.groupby("service"):
        full = np.arange(part["bucket_start"].min(), part["bucket_start"].max() + bucket_seconds,
                         bucket_seconds)
        part = part.set_index("bucket_start").reindex(full)
        part.index.name = "bucket_start"
        part["service"] = service
        part["requests"] = part["requests"].fillna(0).astype(int)
        part["errors"] = part["errors"].fillna(0).astype(int)
        frames.append(part.reset_index())
    out = pd.concat(frames, ignore_index=True)
    out["error_rate"] = np.where(out["requests"] > 0, out["errors"] / out["requests"].clip(lower=1), 0.0)
    return out[BUCKET_COLUMNS].sort_values(["service", "bucket_start"]).reset_index(drop=True)


def _zscore(value: float, history: deque, min_periods: int, min_std: float) -> Optional[float]:
    if value is None or np.isnan(value) or len(history) < min_periods:
        return None
    arr = np.fromiter(history, dtype=float)
    std = max(float(arr.std(ddof=1)) if len(arr) > 1 else 0.0, min_std)
    return (value - float(arr.mean())) / std


def _baseline(history: deque) -> Optional[float]:
    return float(np.mean(history)) if history else None


def _iforest_scores(part: pd.DataFrame, s: Settings) -> tuple[np.ndarray, np.ndarray]:
    """Return (score, flag) arrays aligned with `part`. Score: higher = more anomalous."""
    n = len(part)
    score = np.full(n, np.nan)
    flag = np.zeros(n, dtype=bool)
    active = (part["requests"] >= s.min_requests).to_numpy()
    if active.sum() < s.iforest_min_buckets:
        return score, flag
    from sklearn.ensemble import IsolationForest  # imported lazily: keeps API startup fast

    lat = part["p95_latency_ms"].to_numpy(dtype=float)
    lat = np.where(np.isnan(lat), np.nanmedian(lat) if not np.all(np.isnan(lat)) else 0.0, lat)
    X = np.column_stack([
        part["error_rate"].to_numpy(dtype=float),
        lat,
        np.log1p(part["requests"].to_numpy(dtype=float)),
    ])[active]
    # Robust scaling so no single feature dominates the random splits.
    med = np.median(X, axis=0)
    iqr = np.subtract(*np.percentile(X, [75, 25], axis=0))
    X = (X - med) / np.where(iqr > 0, iqr, 1.0)
    model = IsolationForest(n_estimators=200, contamination=s.iforest_contamination, random_state=42)
    model.fit(X)
    score[active] = -model.score_samples(X)
    flag[active] = model.predict(X) == -1
    return score, flag


def score_buckets(buckets: pd.DataFrame, s: Settings) -> pd.DataFrame:
    """Add detection columns to bucketized data."""
    if buckets.empty:
        cols = BUCKET_COLUMNS + ["error_z", "latency_z", "p_value", "baseline_error_rate", "baseline_p95_ms",
                                 "iforest_score", "iforest_flag", "is_anomaly", "reasons", "severity",
                                 "health"]
        return pd.DataFrame(columns=cols)

    results = []
    for _, part in buckets.groupby("service", sort=False):
        part = part.sort_values("bucket_start").reset_index(drop=True)
        if_score, if_flag = _iforest_scores(part, s)
        err_hist: deque = deque(maxlen=s.window)
        lat_hist: deque = deque(maxlen=s.window)
        rows = []
        for i, r in enumerate(part.itertuples(index=False)):
            enough = r.requests >= s.min_requests
            lat = float(r.p95_latency_ms) if pd.notna(r.p95_latency_ms) else np.nan
            base_err, base_lat = _baseline(err_hist), _baseline(lat_hist)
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
            if lat_spike:
                reasons.append("latency_spike")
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
                critical = (r.error_rate >= s.critical_error_rate or
                            (lat_spike and base_lat is not None and lat >= s.critical_latency_factor * base_lat))
                severity = "critical" if critical else "warning"

            # Health score 0-100: error rate dominates, latency regression vs baseline penalises.
            health = None
            if r.requests > 0:
                lat_pen = 0.0
                if base_lat and not np.isnan(lat) and base_lat > 0:
                    lat_pen = min(30.0, max(0.0, (lat / base_lat - 1.0) * 15.0))
                health = max(0.0, 100.0 - min(70.0, r.error_rate * 200.0) - lat_pen)

            # Only learn from "normal" buckets so incidents don't poison the baseline.
            if enough and not is_anom:
                err_hist.append(r.error_rate)
                if not np.isnan(lat):
                    lat_hist.append(lat)

            rows.append({
                "error_z": ez, "latency_z": lz, "p_value": p_value,
                "baseline_error_rate": base_err, "baseline_p95_ms": base_lat,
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
