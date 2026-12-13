"""Runtime configuration, read from environment variables with sane defaults."""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # python-dotenv is optional; plain environment variables still work
    load_dotenv = None

# Load ./.env (project root) once. Real environment variables win over the file. Skipped under
# pytest so a developer's real OpenRouter key can never make the test suite call a paid API.
if load_dotenv and "pytest" not in sys.modules:
    load_dotenv(Path(__file__).resolve().parent.parent / ".env", override=False)


def _f(name: str, default: float) -> float:
    return float(os.getenv(name, default))


def _i(name: str, default: int) -> int:
    return int(os.getenv(name, default))


@dataclass(frozen=True)
class Settings:
    db_path: str = field(default_factory=lambda: os.getenv("OBSERVER_DB", "data/observer.db"))
    bucket_seconds: int = field(default_factory=lambda: _i("OBSERVER_BUCKET_SECONDS", 60))
    # Rolling baseline window (in buckets) used for z-scores.
    window: int = field(default_factory=lambda: _i("OBSERVER_WINDOW", 30))
    min_periods: int = field(default_factory=lambda: _i("OBSERVER_MIN_PERIODS", 10))
    z_threshold: float = field(default_factory=lambda: _f("OBSERVER_Z_THRESHOLD", 3.5))
    # Absolute floors so a 1-of-3 blip never pages anyone.
    min_error_rate: float = field(default_factory=lambda: _f("OBSERVER_MIN_ERROR_RATE", 0.05))
    # Binomial significance for error spikes: P(X >= errors | n, baseline) must be below alpha.
    binom_alpha: float = field(default_factory=lambda: _f("OBSERVER_BINOM_ALPHA", 1e-4))
    min_baseline_error_rate: float = field(default_factory=lambda: _f("OBSERVER_MIN_BASELINE_ERROR_RATE", 0.005))
    critical_error_rate: float = field(default_factory=lambda: _f("OBSERVER_CRITICAL_ERROR_RATE", 0.20))
    critical_latency_factor: float = field(default_factory=lambda: _f("OBSERVER_CRITICAL_LATENCY_FACTOR", 5.0))
    min_requests: int = field(default_factory=lambda: _i("OBSERVER_MIN_REQUESTS", 10))
    min_latency_ms: float = field(default_factory=lambda: _f("OBSERVER_MIN_LATENCY_MS", 300))
    # Floor on the baseline standard deviation, so a perfectly flat baseline doesn't give z=inf.
    min_std_error_rate: float = field(default_factory=lambda: _f("OBSERVER_MIN_STD_ERROR_RATE", 0.01))
    min_std_latency_ms: float = field(default_factory=lambda: _f("OBSERVER_MIN_STD_LATENCY_MS", 15))
    # Rate (traffic) rules
    min_baseline_rate: float = field(default_factory=lambda: _f("OBSERVER_MIN_BASELINE_RATE", 20))
    traffic_drop_ratio: float = field(default_factory=lambda: _f("OBSERVER_TRAFFIC_DROP_RATIO", 0.3))
    traffic_surge_factor: float = field(default_factory=lambda: _f("OBSERVER_TRAFFIC_SURGE_FACTOR", 3.0))
    # Minutes of rollups scored per detection run (baseline warm-up + recent history).
    detect_lookback_minutes: int = field(default_factory=lambda: _i("OBSERVER_DETECT_LOOKBACK_MINUTES", 180))
    # IsolationForest
    iforest_contamination: float = field(default_factory=lambda: _f("OBSERVER_IFOREST_CONTAMINATION", 0.02))
    iforest_min_buckets: int = field(default_factory=lambda: _i("OBSERVER_IFOREST_MIN_BUCKETS", 30))
    # Alerting
    webhook_url: str = field(default_factory=lambda: os.getenv("WEBHOOK_URL", ""))
    webhook_secret: str = field(default_factory=lambda: os.getenv("WEBHOOK_SECRET", "observer-dev-secret"))
    webhook_timeout: float = field(default_factory=lambda: _f("WEBHOOK_TIMEOUT", 5))
    # 1 initial attempt + at most this many retries, spaced by the backoff list (seconds).
    webhook_max_retries: int = field(default_factory=lambda: _i("WEBHOOK_MAX_RETRIES", 3))
    webhook_retry_backoff: str = field(default_factory=lambda: os.getenv("WEBHOOK_RETRY_BACKOFF", "30,120,600"))
    delivery_interval_seconds: float = field(default_factory=lambda: _f("OBSERVER_DELIVERY_INTERVAL", 2.0))
    alert_cooldown_seconds: int = field(default_factory=lambda: _i("OBSERVER_ALERT_COOLDOWN_SECONDS", 600))
    # Ingestion limits
    max_body_bytes: int = field(default_factory=lambda: _i("OBSERVER_MAX_BODY_BYTES", 5 * 1024 * 1024))
    max_events_per_request: int = field(default_factory=lambda: _i("OBSERVER_MAX_EVENTS", 10_000))
    max_event_age_seconds: int = field(default_factory=lambda: _i("OBSERVER_MAX_EVENT_AGE_SECONDS", 7 * 24 * 3600))
    max_future_skew_seconds: int = field(default_factory=lambda: _i("OBSERVER_MAX_FUTURE_SKEW_SECONDS", 300))
    # AI layer (OpenRouter). No key -> AI disabled, rules decide alone.
    openrouter_api_key: str = field(default_factory=lambda: os.getenv("OPENROUTER_API_KEY", ""))
    ai_model: str = field(default_factory=lambda: os.getenv("OBSERVER_AI_MODEL", "openai/gpt-oss-120b"))
    ai_timeout_seconds: float = field(default_factory=lambda: _f("OBSERVER_AI_TIMEOUT", 30))
    ai_max_tokens: int = field(default_factory=lambda: _i("OBSERVER_AI_MAX_TOKENS", 2000))
    ai_max_calls_per_run: int = field(default_factory=lambda: _i("OBSERVER_AI_MAX_CALLS_PER_RUN", 4))
    ai_daily_budget_usd: float = field(default_factory=lambda: _f("OBSERVER_AI_DAILY_BUDGET_USD", 5.0))
    ai_breaker_threshold: int = field(default_factory=lambda: _i("OBSERVER_AI_BREAKER_THRESHOLD", 3))
    ai_breaker_cooldown_seconds: float = field(default_factory=lambda: _f("OBSERVER_AI_BREAKER_COOLDOWN", 300))
    # rules_first (default, demo): rules decide, AI only annotates.
    # hybrid: rules and AI both on; either can raise, AI can mute a low-confidence warning.
    # ai_first: AI decides while it is available, rules only when it is not.
    ai_decision_mode: str = field(default_factory=lambda: os.getenv("OBSERVER_DECISION_MODE", "rules_first"))
    ai_min_confidence: float = field(default_factory=lambda: _f("OBSERVER_AI_MIN_CONFIDENCE", 0.7))
    ai_noise_confidence: float = field(default_factory=lambda: _f("OBSERVER_AI_NOISE_CONFIDENCE", 0.9))
    public_url: str = field(default_factory=lambda: os.getenv("OBSERVER_PUBLIC_URL", "http://localhost:8000"))


def get_settings() -> Settings:
    return Settings()
