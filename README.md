# Observer: Intelligent Observability & Event Watchdog

A Python, API-first SRE service that **ingests application/platform logs, detects error and
latency anomalies with statistical + ML logic, fires signed webhook alerts when thresholds are
breached, and shows health trends on a dashboard**. It runs on a free, zero-setup database (SQLite)
and needs no cloud resources.

Architecture, data flow, estimates and roadmap: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).
Presentation deck: [`docs/DECK.md`](docs/DECK.md) (Marp Markdown) · [PPTX](docs/deck/Observer-Deck.pptx) · [PDF](docs/deck/Observer-Deck.pdf).

Built for the 2026 New Hire "Vibe Coding" Challenge (Project 3). All code was written by an AI
agent under human architectural direction; see [`prompts.md`](prompts.md) for the full audit log.

![dashboard](docs/dashboard.png)

Alert delivery states (delivered, retrying, dead with replay): [`docs/dashboard-delivery.png`](docs/dashboard-delivery.png).

---

## Quick start (about 2 minutes)

Requires Python 3.10+.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env               # optional: add OPENROUTER_API_KEY to turn the AI layer on

uvicorn app.main:app --port 8000
```

Open **http://localhost:8000** and click **Generate demo data**. That resets the database, generates 3
hours of logs across 4 services with 3 injected incidents, ingests them, runs detection and fires
alerts. The charts and alert feed fill in straight away.

Interactive API docs (Swagger) are at **http://localhost:8000/docs**.

### Other ways to feed it

```bash
# 1) Generate a log file (mixed JSON / plain text / nginx formats) and send it in batches
python scripts/generate_logs.py --minutes 180 --out data/sample.log
python scripts/ingest_file.py data/sample.log --default-service api-gateway

# 2) Live mode: stream logs in real time; a payments outage starts after 2 minutes
python scripts/stream_logs.py --incident-after 120

# 3) Send structured JSON events (the primary contract). Use a recent timestamp:
#    events older than 7 days or more than 5 min in the future are rejected.
curl -X POST http://localhost:8000/ingest -H "Content-Type: application/json" -d '{
  "events": [{"timestamp": "'$(date -u +%Y-%m-%dT%H:%M:%SZ)'", "service": "payments",
              "level": "ERROR", "status": 500, "latency_ms": 812, "message": "DB timeout",
              "event_id": "evt-001"}]}'
```

### Run the tests

```bash
pytest -q          # 106 tests: ingestion contract, rollups, detector accuracy, alert outbox, AI layer (mocked), API end-to-end
```

---

## Architecture

```mermaid
flowchart LR
    A[Log sources<br/>JSON events · text · nginx] -->|POST /ingest| B[Ingestion + parser<br/>validate · dedup · limits]
    B -->|one transaction| C[(SQLite<br/>logs + metrics_minute<br/>RED rollups)]
    C --> D[Rule layer<br/>z-score + binomial<br/>+ IsolationForest]
    D -->|onset minutes only| AI[AI layer · OpenRouter<br/>compact evidence → JSON verdict<br/>guardrails · budget · breaker]
    D --> F{Decision engine<br/>rules_first · hybrid · ai_first}
    AI -->|category · cause · confidence| F
    F -->|anomaly + alert, one transaction| G[(anomalies<br/>alerts outbox · ai_runs)]
    G --> H[Delivery worker<br/>HMAC · 1 + 3 retries · dead letter]
    H -->|POST signed JSON| I[Webhook<br/>built-in sink or any URL]
    C & G --> K[Read API] --> L[Dashboard]
```

Pre-rendered: [`docs/diagrams/architecture-current.png`](docs/diagrams/architecture-current.png).
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) is the earlier design review (v0.1) that led to
the rollups, outbox and AI layer; [`docs/PLAN-v0.3.md`](docs/PLAN-v0.3.md) is the plan they were
built from, and [`docs/ROADMAP.md`](docs/ROADMAP.md) lists deferred work.

| Module | Responsibility |
|---|---|
| `app/ingest.py` | Ingestion contract: body decoding, limits, per-event validation, dedup, transactional storage. |
| `app/parser.py` | Auto-detects JSON lines, plain-text (`TS LEVEL [service] msg k=v`) and nginx/Apache combined logs. Normalises timestamp (UTC), service, level, HTTP status and latency. A line is an **error** if the level is ERROR/CRITICAL/FATAL or the status is 5xx. 4xx is deliberately *not* counted, because a client error isn't our outage. |
| `app/rollups.py` | Per-service, per-minute RED rollups (`metrics_minute`) updated at ingest, with a latency histogram for p95. |
| `app/detector.py` | Rule layer: rolling z-scores, binomial test, traffic drop/surge, IsolationForest, severity and explanations. |
| `app/ai.py` | AI layer: builds compact evidence, calls OpenRouter with a strict JSON schema, validates the verdict, circuit breaker and daily budget, `ai_runs` audit. |
| `app/pipeline.py` | Orchestration: rules → AI → decision engine (`decide`) → persist anomaly + alert. Single-flight detection guard and retention. |
| `app/alerts.py` | Webhook payload (with `source` and `ai` block), HMAC-SHA256 signing, cooldown/escalation, transactional outbox and retrying delivery worker. |
| `app/db.py` | SQLite schema: `logs`, `metrics_minute`, `anomalies`, `alerts`, `ai_runs`, `webhook_inbox`. WAL mode, forward migrations. |
| `app/main.py` | FastAPI app, read APIs, `/ai/status`, dashboard serving. |
| `app/simulator.py` | Synthetic multi-service traffic with injectable incidents. |

## Ingestion API (component 1)

`POST /ingest` is the only write path. The **hardened contract is JSON events**:

```json
{"events": [{"timestamp": "2026-12-13T08:00:01Z", "service": "payments", "level": "ERROR",
             "status": 500, "latency_ms": 812, "message": "DB timeout", "event_id": "evt-001"}],
 "default_service": "payments"}
```

Also accepted, best-effort: `{"lines": ["raw line", ...]}` and `application/x-ndjson` /
`text/plain` bodies with one line per log, in any supported format.

| Field | Rule |
|---|---|
| `timestamp` (or `ts`, `time`, `@timestamp`) | **Required.** ISO-8601, or epoch in s/ms/µs/ns. Must be within the last 7 days and at most 5 min in the future. Never defaulted to "now", because a backfill without timestamps would land in one minute and look like a huge spike. |
| `service` | Optional. Falls back to `default_service`. 64 characters maximum. |
| `level`, `status`, `latency_ms` | Optional and lenient. An invalid value (status outside 100–599, negative latency, a non-string level) is dropped and reported as a warning, and the event is kept. |
| `message` | Optional. Truncated to 2,000 characters, with a warning. |
| `event_id` | Optional idempotency key. |

**Behaviour**

| Case | Result |
|---|---|
| Valid batch | `200` with `accepted`, `duplicates`, `rejected`, `request_id` |
| Some events invalid | `200`, **partial success**: good events stored, bad ones listed in `errors` by index and reason |
| Every event invalid | `422` with the same `errors` list |
| Same event sent again (retry or replay) | Skipped and counted in `duplicates`. The key is `event_id` if present, otherwise a hash of the original event, so retries are safe. |
| Empty / whitespace body, malformed JSON, not UTF-8 | `400` |
| Wrong shape (`[]`, missing `events`, both `events` and `lines`, empty list) | `422` |
| Body over 5 MB (checked while streaming, even without `Content-Length`) or over 10,000 events | `413`. Split the batch; `scripts/ingest_file.py` does this. |
| Unsupported `Content-Type` | `415` |
| Database locked or unavailable | `503` + `Retry-After: 5`. Nothing is half-written, because each request is one transaction. |

Detection runs **after** the response by default (`detect=async`). Use `detect=sync` to get the
detection result in the response, or `detect=off` for bulk loads. Parsing, storage and detection run
in a worker thread and never block the server. Concurrent detection requests are coalesced, so only
one runs at a time.

**Known limits (accepted for the MVP)**
* Two *genuinely identical* events (same raw line or JSON, no `event_id`) are treated as one.
  That's only realistic for second-precision text logs from the same client.
* Late events are accepted up to 7 days old, but a minute that was already scored is not re-alerted.
* The text/nginx paths are best effort: they're parsed with regexes, and a line that doesn't match
  is rejected rather than guessed.
* No auth, rate limiting or per-service cardinality cap. There's no compression (`gzip`) support either.
* Limits are per request, not per client. One client can still send many requests.

## How the detection ("AI logic") works

Detection tracks the industry-standard **RED** metrics per service per minute: **Rate**
(requests/min), **Errors** (error rate) and **Duration** (p95 latency). These come from a
`metrics_minute` **rollup table** that ingestion updates in the same transaction as the raw insert,
so detection and the dashboard never re-read raw logs. A detection run scores the last 3 hours of
rollups, which takes about 120 ms whether that's 50k or 700k log lines.

| Rule | Fires when |
|---|---|
| Error spike | error-rate z ≥ 3.5 **and** binomial p < 1e-4 **and** rate ≥ 5% (single minute, or a 3-minute window for low-traffic services) |
| Latency spike | p95 z ≥ 3.5 and p95 ≥ 300 ms |
| Traffic drop | requests ≤ 30% of baseline (baseline ≥ 20 req/min). ≤ 10% is critical, which catches a service that has gone silent. |
| Traffic surge | requests ≥ 3× baseline |

The signals behind the rules:

1. **Anomaly-aware rolling z-score.** Each bucket's error rate and p95 latency are compared with
   the mean and standard deviation of the previous 30 *non-anomalous* buckets. Leaving out anomalous
   buckets matters. With a naive rolling mean, a 20-minute outage "teaches" the baseline that 40%
   errors is normal and the detector goes quiet halfway through the incident (a test covers this).
2. **Binomial significance test.** A z-score ignores sample size: 3 errors in 30 requests is "10%"
   with a huge z, yet it happens by chance constantly. An error spike must also satisfy
   `P(X ≥ errors | n = requests, p = baseline) < 1e-4`. On the sample data this one change removed all 5
   false-positive minutes (out of 24 flagged) and kept every real incident.
3. **IsolationForest** (scikit-learn, unsupervised) fitted per service on
   `[error_rate, p95_latency, log(volume)]`. It catches odd *combinations* that no single metric
   exposes. Used alone it's noisy, so it only raises an anomaly when a metric is also moderately
   elevated (z ≥ 2) and above its floor. Otherwise it serves as corroborating evidence in the alert.

**Absolute floors** (≥10 requests, ≥5% error rate, ≥300 ms p95) stop alerts that are statistically
significant but don't matter operationally. **Severity** is `critical` when the error rate is ≥20% or
p95 is ≥5× the baseline, and `warning` otherwise.

Every anomaly gets a **plain-English explanation** built from the evidence, for example:

> payments error rate hit 44.4% (24/54 requests) against a baseline of 1.1% (z=31.6, binomial
> p=2.2e-32). payments p95 latency rose to 458 ms against a baseline of 193 ms (z=15.9).
> IsolationForest independently confirmed this bucket as an outlier. Top error messages:
> "DB connection pool exhausted (timeout=5000ms)" x21; …

### Measured on one run of the bundled sample (3h, 4 services, ~52k lines, 3 incidents)

| | Result |
|---|---|
| Incidents detected | 3 / 3 (payments outage, inventory deadlocks, auth latency regression) |
| False-positive anomalies outside incident windows | 0 |
| Alerts delivered | 3–4 (one per incident, plus an occasional warning→critical escalation) instead of 16–19 (one per anomalous minute) |
| Detection run time | ~120 ms per run (reads rollups, not raw logs) |

## The AI layer (OpenRouter)

The rule layer above is fast, free and explainable, but it only knows numbers. The AI layer adds
judgement: *what kind* of incident this is, whether several services share one cause, and whether
a borderline blip is worth a page. It runs through the **OpenRouter Python SDK**
(`openrouter.OpenRouter().chat.send(...)`), so the model is one env var
(`OBSERVER_AI_MODEL`, default `openai/gpt-oss-120b`).

**What the model sees: compact evidence, never raw logs.** One call covers every service for one
minute (`app/ai.py: build_evidence`), about 2–3k tokens whatever the log volume:

* the last 15 minutes of Rate / Errors / Duration plus their baselines,
* what the rules found (reasons, z-scores, binomial p-value),
* the top 4 error-message *templates* of the last 5 minutes, with numbers, IPs, UUIDs and hex
  masked (`timeout after <n>ms calling <ip>`), counts, and a `new` flag if the template didn't
  appear in the hour before.

**What it returns:** strict JSON (OpenRouter `response_format: json_schema, strict: true`):
per service `anomalous`, `severity`, `confidence`, `category` (dependency_failure,
deployment_regression, capacity_saturation, traffic_loss, …, noise), `probable_cause`, `evidence`,
`correlated_services`.

**When it is called (cost control).** Not every minute. Only at the *onset* of a stretch where the
rules fired or a metric is suspicious (z ≥ 2, above the floors, and binomial p < 1%), at most
`OBSERVER_AI_MAX_CALLS_PER_RUN` (4) per run, and never twice for the same minute. A verdict also
covers the next 10 minutes of the same incident. Measured on 3 h of simulated traffic: ~3 calls on
clean traffic, ~6 with three incidents. In the live run with `openai/gpt-oss-120b`, 8 calls cost
$0.0057 in total (under $0.001 per call). A hard daily cap
(`OBSERVER_AI_DAILY_BUDGET_USD`, $5) stops calls when reached.

**Guardrails: the AI never gets the last word on facts.** `validate()` drops services that aren't
in the evidence, rejects an "anomalous" claim for a service with no supporting signal at all,
caps an unsupported "critical" to warning, clamps confidence, and strips unknown correlated
services. Invalid JSON, timeouts, HTTP errors and refusals all count as "AI unavailable". After 3
consecutive failures a circuit breaker skips the AI for 5 minutes.

**How the two layers decide** (`OBSERVER_DECISION_MODE`):

| Mode | Behaviour |
|---|---|
| `rules_first` (default) | Rules decide; the AI only annotates (category and probable cause in the alert). Chosen for the demo so every page is backed by the rules. |
| `hybrid` | Rules and AI both on. Rules hit + AI agrees → source `both`, the AI cause leads the alert text. AI-only finding with confidence ≥ 0.7 → source `ai` alert. AI calls a rule hit `noise` with confidence ≥ 0.9 → anomaly stored, alert muted (`ai_noise`). |
| `ai_first` | The AI decides while it is available: a rule hit it rejects is muted. Rules alone decide when the AI is down. |

In every mode a **critical** rule finding always pages: the AI can't mute it. With no
`OPENROUTER_API_KEY` the AI is off and the system is exactly the rule engine above.

Endpoints: `GET /ai/status` (active / disabled / circuit_open / budget_exceeded, calls and cost
in 24 h) and `GET /ai/runs` (each call's latency, tokens, cost and validated verdicts). The
dashboard has an "AI analyst" tile, and each alert shows a `rules` / `AI only` / `rules + AI` badge.
Webhook payloads carry `source` and an `ai` block (model, category, probable_cause, confidence,
correlated_services).

The AI path is covered by 16 tests with a mocked OpenRouter client and was verified live against OpenRouter (`openai/gpt-oss-120b`: 8 calls for $0.006). See Known limitations.

![dashboard with AI on](docs/dashboard-ai-live.png)

## Alerting

* **Simulated webhook.** By default alerts go to the built-in sink (`internal://webhook-sink`) and
  show up in `GET /webhook/inbox`. Set `WEBHOOK_URL` to send real HTTP POSTs anywhere: the app's
  own `http://localhost:8000/webhook/sink`, `https://webhook.site/...`, or a Slack-compatible relay.
* **Signed.** Header `X-Observer-Signature: sha256=<HMAC of body>` using `WEBHOOK_SECRET`. The sink
  rejects bad signatures with 401.
* **Durable delivery (transactional outbox).** An alert is stored as `pending` in the **same
  transaction** as its anomaly, so a crash can't leave an anomaly that never pages. A background
  worker sends it straight away and keeps retrying. Detection never waits on the network.
* **Retry policy: 1 attempt + max 3 retries** (`WEBHOOK_MAX_RETRIES=3`), spaced 30 s → 2 min →
  10 min (`WEBHOOK_RETRY_BACKOFF`). A receiver's `Retry-After` wins if it's longer. Network errors,
  5xx, 408 and 429 are retried. Any other 4xx is permanent.
* **Dead letter.** After the last retry the alert becomes `dead`. It's shown on the dashboard with
  a **Replay** button (`POST /alerts/{id}/retry`). A dead alert doesn't hold the cooldown, so if
  the incident continues, the next anomalous minute opens a fresh alert.
* **At-least-once.** Each alert has a stable `X-Observer-Alert-Id` (plus `X-Observer-Attempt`).
  Receivers should dedupe on it, because a crash mid-send can cause one resend.
* **Cooldown (10 min, in log time)** turns a multi-minute incident into one alert. A **critical**
  anomaly breaks through a cooldown that only covered warnings, which is escalation.
* **Idempotent.** Anomalies are unique per (service, minute), so re-running detection never re-alerts.
* **Audit trail.** Every alert, including suppressed ones, is stored in `alerts` with its payload,
  HTTP status, attempts and error.

Example payload:

```json
{
  "event": "observer.anomaly.detected",
  "severity": "critical",
  "service": "payments",
  "window_start": "2026-12-13T07:26:00+00:00",
  "window_seconds": 60,
  "reasons": ["error_rate_spike", "latency_spike", "isolation_forest"],
  "metrics": {"requests": 54, "errors": 24, "error_rate": 0.4444, "p95_latency_ms": 458.2,
              "error_z": 31.64, "latency_z": 15.86, "binomial_p_value": 2.2e-32, "iforest_score": 0.759},
  "summary": "payments error rate hit 44.4% ...",
  "dashboard_url": "http://localhost:8000/?service=payments",
  "anomaly_id": 12
}
```

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/ingest?detect=async\|sync\|off` | Ingest logs. Primary contract: JSON `{"events": [...]}`; `{"lines": [...]}`, NDJSON and `text/plain` are best effort. Detection runs after the response (`async`, default), inline with the result in the response (`sync`), or not at all (`off`). |
| POST | `/detect` | Run detection over the last 3 h of rollups and alert on new anomalies |
| POST | `/simulate` | Demo: reset, generate logs with incidents, ingest and detect |
| POST | `/admin/reset` | Wipe all data |
| GET | `/services` | Per-service health over the last 15 min (status, health score, error %, p95) |
| GET | `/metrics/timeseries?service=&minutes=` | Per-minute metrics and detector output |
| GET | `/anomalies` | Detected anomalies with explanations |
| GET | `/alerts?status=&include_suppressed=` | Alert outbox: pending (next retry), delivered, dead, suppressed |
| POST | `/alerts/{id}/retry` | Replay a dead alert |
| POST | `/webhook/sink` | Example receiver that verifies the signature |
| GET | `/webhook/inbox` | What the sink received |
| GET | `/ai/status` | AI layer state (active, disabled, circuit_open, budget_exceeded), model, decision mode, calls and cost in 24 h |
| GET | `/ai/runs` | Recent AI calls: latency, tokens, cost, validated verdicts |
| GET | `/health` | Liveness |
| GET | `/` | Dashboard |

## Configuration (environment variables)

Settings are read from the environment, and from a **`.env` file** in the project root if present
(real environment variables win). Start from the template:

```bash
cp .env.example .env      # then paste your OPENROUTER_API_KEY into .env
```

`.env` is git-ignored so keys never get committed; `.env.example` is the documented template.
The test suite ignores `.env`, so a real key can't trigger paid AI calls during `pytest`.

| Variable | Default | Meaning |
|---|---|---|
| `OBSERVER_DB` | `data/observer.db` | SQLite file |
| `WEBHOOK_URL` | *(empty → internal sink)* | Where alerts are POSTed |
| `WEBHOOK_SECRET` | `observer-dev-secret` | HMAC key. **Change it outside a demo.** |
| `OBSERVER_Z_THRESHOLD` | `3.5` | z-score needed for a spike |
| `OBSERVER_BINOM_ALPHA` | `1e-4` | Binomial significance level for error spikes |
| `OBSERVER_WINDOW` / `OBSERVER_MIN_PERIODS` | `30` / `10` | Baseline length / warm-up buckets |
| `OBSERVER_MIN_ERROR_RATE` | `0.05` | Error-rate floor |
| `OBSERVER_MIN_REQUESTS` | `10` | Minimum requests per bucket to score it |
| `OBSERVER_MIN_LATENCY_MS` | `300` | p95 floor for latency spikes |
| `OBSERVER_ALERT_COOLDOWN_SECONDS` | `600` | Alert cooldown per service |
| `WEBHOOK_MAX_RETRIES` | `3` | Retries after the first attempt |
| `WEBHOOK_RETRY_BACKOFF` | `30,120,600` | Seconds before retry 1, 2, 3 |
| `OBSERVER_IFOREST_CONTAMINATION` | `0.02` | IsolationForest outlier share |
| `OPENROUTER_API_KEY` | *(empty → AI off)* | Enables the AI layer |
| `OBSERVER_AI_MODEL` | `openai/gpt-oss-120b` | Any OpenRouter model slug |
| `OBSERVER_DECISION_MODE` | `rules_first` | `hybrid`, `ai_first` or `rules_first` |
| `OBSERVER_AI_DAILY_BUDGET_USD` | `5` | Stop calling the AI after this spend in 24 h |
| `OBSERVER_AI_MAX_CALLS_PER_RUN` | `4` | Parallel AI calls per detection run |
| `OBSERVER_AI_TIMEOUT` | `30` | Seconds per AI call |
| `OBSERVER_AI_MIN_CONFIDENCE` / `OBSERVER_AI_NOISE_CONFIDENCE` | `0.7` / `0.9` | AI-only alert / AI mute thresholds |

## Known limitations (found in live AI testing)

* **The AI mislabels some incident categories.** In the live run, a DB connection-pool outage in
  payments was labelled `other` instead of `dependency_failure`, and inventory deadlocks were
  labelled `traffic_surge`. The probable-cause text was right in both cases; the label was not.
* **AI-only alerts can fire on background noise.** In `hybrid` mode the AI raised two "AI only"
  payments alerts on normal 5–8% error blips where no incident was injected, and called one of
  them a "deployment regression" with no deployment in the evidence.
* **Mitigation for the MVP:** the default decision mode is `rules_first`, so every alert is
  raised by the rules and the AI only adds its explanation. Tightening AI-only alerts and the
  category labels is on the [roadmap](docs/ROADMAP.md).
* The live test used a small open model; a stronger model is likely to label better but this has
  not been measured.

## Design decisions and honest limitations

* **SQLite instead of Postgres**: free, zero-setup, and plenty for one node at demo scale.
  `db.py` is the only module that touches SQL, so swapping in Postgres is a contained change.
* **p95 comes from a log-scale histogram** (within 5% of the exact nearest-rank value), not exact.
* **IsolationForest is cached in memory** and refitted at most every 15 min of log time. A restart
  refits it.
* **No seasonality model.** The baseline is the last 30 minutes, so a regular daily peak that's
  steeper than that window could alert. Next step: weekly/daily seasonal baselines (e.g. STL).
* **Rule explanations are deterministic templates**; the AI cause is added on top when the AI
  layer is on. If the AI is down, alerts still carry the reproducible rule explanation.
* **No auth on the API.** Put it behind a gateway or add API keys before exposing it.
* The last, still-filling minute is never scored, to avoid alerting on half-empty buckets.

## Project layout

```
app/          FastAPI app, parser, detector, alerts, pipeline, simulator, static dashboard
scripts/      generate_logs.py (sample file), ingest_file.py (batched upload), stream_logs.py (live demo)
tests/        pytest suite
prompts.md    full prompt audit log
```

Chart.js 4.4.1 (MIT) is vendored under `app/static/vendor/` so the dashboard works offline.
