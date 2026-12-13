# Plan v0.3: RED metrics, two-layer detection (AI + rules), durable alert delivery

Status: **Steps 1–3 built** (rollups + RED rules; alert outbox with max 3 retries; AI layer on OpenRouter with hybrid / ai_first / rules_first decision modes; `rules_first` is the demo default). Step 4 partly built (AI tile, source badges). The AI layer was built on the OpenRouter SDK instead of the Anthropic SDK at the reviewer's request; see README → The AI layer. Steps are in build order, and each one ships with tests.

## 0. Answers to the review questions

**Q1. Detection re-reads 24h of raw logs.** Confirmed. That's the dominant cost (3 s/run at 428k
events/day, growing linearly with volume). Fixed in Step 1.

**Q2. What happens if the webhook fails? Is there a retry?** Partly, and it isn't good enough:
* Today: **3 attempts** inside the same detection run, with 0.5 s → 1 s backoff and a 5 s timeout
  each. It retries on network errors, 5xx and 429, and never on other 4xx.
* Then the alert is marked `failed`, and **it is never retried again**. The anomaly row already
  exists, so later runs skip it. If the receiver is down for 1 minute, that page is lost.
* Fixed in Step 4 with a durable outbox.

**Q3. Which metrics does the industry track?** The two standard frameworks are Google SRE's
**Four Golden Signals** (latency, traffic, errors, saturation) and Tom Wilkie's **RED method** for
request-driven services (**Rate, Errors, Duration**). Saturation needs CPU, memory or queue depth,
which app logs don't contain, so for a log-based watchdog the top 3 are RED:

| # | Metric (per service, per minute) | Detects | Today |
|---|---|---|---|
| 1 | **Rate**: requests/min | Traffic collapse (service down, silent) or surge | Not alerted ✗ |
| 2 | **Errors**: error rate = 5xx or ERROR / total | Outages, bad deploys | Alerted ✓ |
| 3 | **Duration**: p95 latency | Slowdowns, saturation symptoms | Alerted ✓ |

## 1. Per-minute rollups (fixes the cost problem)
* New table `metrics_minute(service, minute, requests, errors, latency_hist)`, keyed by
  (service, minute). Ingest upserts counts in the same transaction as the raw insert. p95 comes
  from a fixed log-scale latency histogram (about 40 buckets, error under 5%), so raw logs are never
  re-read.
* Detection and the dashboard read rollups only: about 1,440 rows per service per day instead of
  hundreds of thousands of raw rows.
* Raw logs are kept only for message samples and the AI layer's context. A retention job deletes
  logs older than 7 days.
* Target: a detection run takes **< 200 ms** at 0.5 M events/day and stays flat as volume grows.

## 2. Rule layer (deterministic, on RED)
* The existing logic, moved onto rollups: error spike = z + binomial test + floors; latency spike =
  z + floor; **new rate rules**: traffic drop below 30% of baseline (with ≥ 20 req/min baseline) and
  surge above 3×.
* Fix the small-service blind spot: when a minute has too few requests, evaluate a sliding
  3-minute window.
* The IsolationForest is retired, because the AI layer takes over the role of detecting odd
  combinations. That's one less model to explain.

## 3. AI layer (Claude)
**Push back on "the AI ingests the logs":** sending raw logs to an LLM on every ingest is slow
(seconds), expensive (it scales with volume), and LLMs are weak at numeric time-series
detection. The pattern used in practice is to give the LLM **compact evidence**, not the
firehose, and use it for judgement: classification, correlation across services, root-cause
hints, and suppressing noise.

* **Cadence:** one call per evaluation window (each closed minute), covering all services. It is
  never called per event.
* **Input (about 2–3k tokens):** for each service, the last 30 minutes of RED rollups, the rule
  layer's findings, and the top error-message *templates* (numbers and IDs masked, counted, with
  new templates flagged).
* **Output:** structured JSON (Claude structured outputs) such as
  `{anomalies: [{service, metric, severity, confidence, evidence, probable_cause}], healthy_services: [...]}`.
* **Guardrails:** every AI claim is checked against the rollups. An unknown service or metric, or
  numbers that disagree with stored data, get dropped. There's a hard timeout, a daily cost cap, and
  a circuit breaker after 3 consecutive failures.
* **Model:** `claude-opus-5-5` by default, configurable with `OBSERVER_AI_MODEL`. The cost estimate
  is below.
* **Fallback:** with no API key, a timeout, an error, a refusal or invalid output, the rule layer's
  verdict stands. Each anomaly records `source = ai | rules | both`, and the dashboard shows which
  layer is active.

| Model | Per call (≈2.5k in / 0.4k out) | Per day (1 call/min) |
|---|---|---|
| Claude Opus 5.5 ($4 / $20 per M tokens) | ≈ $0.018 | ≈ **$26** |
| Claude Sonnet 5.5 ($2 / $10) | ≈ $0.009 | ≈ $13 |
| Claude Haiku 5.5 ($0.10 / $0.50) | ≈ $0.0005 | ≈ $0.65 |

Optional cost cut: only call the AI when the rule layer sees *something* (z ≥ 2 anywhere) or
every 5 minutes as a heartbeat. That lowers calls by roughly 80–95%.

## 4. Durable alert delivery (transactional outbox)
* The anomaly and its alert row (`pending`) are written in **one transaction**, so an alert can't
  be lost by a crash.
* A delivery worker (background thread) picks up `pending` alerts whose `next_attempt_at` has
  passed. It tries up to **6 attempts over about 30 minutes**, with exponential backoff and jitter
  (30 s, 1 m, 2 m, 4 m, 8 m, 16 m) and a 5 s timeout.
* Retry on network errors, 5xx and 429 (honouring `Retry-After`). Other 4xx responses go
  straight to `dead`.
* After the last attempt the alert goes to `dead` (dead letter): it shows on the dashboard and can
  be replayed with `POST /alerts/{id}/retry`.
* Delivery is at least once, and receivers dedupe on the `X-Observer-Alert-Id` header.

## 5. Dashboard and ops
* RED charts (Rate is new); anomaly source badges (AI / rules); an AI-layer status tile
  (active, fallback, cost today); an alert delivery state (pending, delivered, dead).

## Test plan
* Rollups: p95 from the histogram stays within 5% of exact; upserts are idempotent with ingest dedup.
* Rules: traffic drop, surge and small-service window cases; no false positives on clean data.
* AI layer with a **mocked Claude client**: a valid verdict, a hallucinated service that gets
  dropped, a timeout / 5xx / refusal / invalid JSON that falls back to rules, the circuit breaker,
  and the cost cap.
* Outbox: a receiver that's down then up gets delivered on retry; a 4xx goes dead; a crash between
  anomaly and alert loses nothing; delivery is at least once with a stable alert id.

## Order and rough effort
1. Rollups + RED rule layer (≈1.5 h) → 2. Outbox (≈1 h) → 3. AI layer + fallback (≈1.5 h)
→ 4. Dashboard (≈0.5 h). Total about 4.5 h, which ends around 5.5 h on the challenge clock.
