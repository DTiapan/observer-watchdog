---
marp: true
theme: default
paginate: true
size: 16:9
style: |
  section { font-family: "Inter", "Helvetica Neue", Arial, sans-serif; font-size: 26px; color: #1f2328; padding: 56px 64px; }
  h1 { font-size: 44px; color: #0b3d91; margin-bottom: 0.3em; }
  h2 { font-size: 36px; color: #0b3d91; margin-bottom: 0.4em; }
  table { font-size: 21px; }
  th { background: #eef3fb; }
  code { font-size: 0.85em; }
  .small { font-size: 19px; color: #57606a; }
  section.lead { justify-content: center; }
  section.lead h1 { font-size: 56px; }
  img[alt~="center"] { display: block; margin: 0 auto; }
---

<!-- _class: lead -->
<!-- _paginate: false -->

# Observer · Event Watchdog

**Intelligent Observability & Event Watchdog**
2026 New Hire Challenge · Project 3

Python · API-first · SQLite · rules + AI · signed webhook alerts · live dashboard

<span class="small">Repo: github.com/DTiapan/observer-watchdog · Built by an AI agent under human architectural review (prompts.md)</span>

---

## The problem

On-call engineers drown in logs but miss the minute that matters.

- Errors and latency spikes are buried in **mixed log formats** (JSON, plain text, nginx)
- Static thresholds either **page on noise** or **stay quiet during real outages**
- Alerts that do fire are just numbers: **"what kind of incident is this?"** is left to a human at 3 a.m.

**Goal:** ingest logs → detect spikes with statistics + AI → fire a webhook alert → show health trends.

---

## Requirements → what we built

| Brief requirement | Delivered |
|---|---|
| Parse application / platform logs | `POST /ingest`: JSON events (hardened contract), plus text, nginx, NDJSON |
| Detect anomalies / error spikes with AI logic | RED rule layer (z-score + binomial test + IsolationForest) **+ LLM analyst via OpenRouter** |
| Trigger a simulated webhook alert | HMAC-signed POST, built-in sink, outbox with 1 + 3 retries |
| Visualize health trends | Live dashboard: Rate / Errors / Duration charts, health table, alert feed |
| Free database | SQLite (WAL), zero setup |
| API-first | FastAPI, OpenAPI docs at `/docs`, every dashboard number comes from an API |

---

## Architecture

![h:470 center](diagrams/architecture-deck.png)

<span class="small">One FastAPI process. Ingest writes logs and per-minute RED rollups in one transaction; detection reads only rollups (~120 ms per run, independent of log volume).</span>

---

## Ingestion: a contract, not a best guess

- `{"events": [...]}` with a **required timestamp** (never defaulted to "now": a backfill would look like one giant spike)
- **Partial success**: good events stored, bad ones returned by index with a reason
- **Idempotent**: dedup on `event_id` or a hash of the original event, so retries are safe
- Limits: 5 MB streamed check, 10k events → `413`; DB busy → `503 + Retry-After`
- `detect=async | sync | off`: detection never blocks the response

<span class="small">Measured: ~31k events/s in-process. 45 ingestion tests cover empty, malformed, duplicate, oversized and out-of-window payloads.</span>

---

## Detection layer 1: rules on RED metrics

**Rate · Errors · Duration** per service per minute, against an anomaly-aware 30-minute baseline.

| Signal | Why it is there |
|---|---|
| Rolling z-score (excluding anomalous minutes) | A 20-minute outage can't "teach" the baseline that 40% errors is normal |
| Binomial test, p < 1e-4 | 3 errors in 30 requests is "10%" but happens by chance; removed 5/24 false positives |
| Floors: ≥10 req, ≥5% errors, ≥300 ms p95 | Statistically significant ≠ operationally important |
| IsolationForest | Catches odd *combinations*; corroborates, never pages alone |
| Traffic drop / surge | A service that goes silent is an outage too |

<span class="small">10-seed sweep: 30/30 injected incidents caught, 2 false-positive minutes, 0 anomalies on clean traffic.</span>

---

## Detection layer 2: the AI analyst

- **Compact evidence, not raw logs:** 15-min RED series + baselines + rule findings + top error *templates* (`timeout after <n>ms calling <ip>`), ~2–3k tokens whatever the volume
- **Strict JSON verdict** per service: anomalous, severity, confidence, category, probable cause, correlated services
- **Called only at incident onsets:** ~3 calls per 3 h of clean traffic; live run with `openai/gpt-oss-120b`: **8 calls, $0.0057**
- **Guardrails:** unknown services dropped, a service with no signal at all can't be flagged, "critical" needs rule evidence, circuit breaker, $5/day cap
- **Fallback:** no key, timeout, bad JSON or refusal → rules decide alone

---

## How rules and AI decide together

| `OBSERVER_DECISION_MODE` | Behaviour |
|---|---|
| **`rules_first` (demo default)** | Rules decide every page; the AI adds category + probable cause |
| `hybrid` | AI can confirm, raise its own alert (confidence ≥ 0.7) or mute a warning it calls noise (≥ 0.9) |
| `ai_first` | AI decides while available; rules take over when it's down |

In every mode, **a critical rule finding always pages**. The AI can't mute it.

---

## Alerting you can trust

- **Transactional outbox:** anomaly + alert written in one transaction, so a crash never loses a page
- **Retries:** 1 attempt + max 3 retries (30 s → 2 min → 10 min), `Retry-After` honoured; 4xx is permanent
- **Dead letter + Replay** button on the dashboard (`POST /alerts/{id}/retry`)
- **HMAC signature** + stable `X-Observer-Alert-Id` for receiver dedup
- **Cooldown** (10 min) turns a multi-minute incident into one alert; **critical escalates** through it

<span class="small">Verified live: flaky receiver → delivered on retry; receiver down → dead after 4 attempts → replayed.</span>

---

## Dashboard: live run with the AI on

![h:540 center](dashboard-ai-live.png)

---

## Known limitations (honest)

- **AI mislabels some categories:** a DB pool outage labelled `other`, inventory deadlocks labelled `traffic_surge` (the cause text was right)
- **AI-only alerts can fire on background noise** (2 in the live `hybrid` run) → demo runs `rules_first`
- 30-minute baseline, **no seasonality**: a steep daily peak could alert
- **No API auth** or rate limiting yet; single node; SQLite
- p95 from a histogram (within 5% of exact)

Deferred work, each with a reason: `docs/ROADMAP.md`

---

## How it was built (vibe-coding workflow)

| Item | Value |
|---|---|
| First working build | 19 min: ingest → detect → webhook → dashboard, 29 tests (first commit, 08:18 UTC) |
| Refinement | +2 h 14 m: ingestion hardening, RED rollups, alert outbox, AI layer, docs |
| Feature freeze | 2 h 33 m, 106 tests |
| Process | Architecture review → plan → component by component, each with tests |
| Human role | Architect and reviewer only; **no manual code edits** |
| Audit log | Every prompt verbatim in `prompts.md` |
| Scope control | MVP guard: anything outside the brief goes to `ROADMAP.md` |
| Cloud | **None used**: runs locally, nothing to decommission |

---

<!-- _class: lead -->

## Try it in 2 minutes

```bash
git clone https://github.com/DTiapan/observer-watchdog && cd observer-watchdog
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # optional: OPENROUTER_API_KEY turns the AI on
uvicorn app.main:app --port 8000
```

Open **localhost:8000** → **Generate demo data** → watch 3 incidents get detected and alerted.

**Thank you · Questions?**
