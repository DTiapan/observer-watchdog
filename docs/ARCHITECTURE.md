# Observer: End-to-End Architecture

Status: MVP v0.2, with the ingestion component hardened. Written using the `system-design` skill
(wondelai/skills, a four-step framework plus an eight-row Quick Diagnostic). Diagram sources are
`docs/diagrams/*.mmd` and render natively on GitHub. The PNGs are pre-rendered copies.

**Quick Diagnostic score: 3 / 10** (2 of 8 rows pass). That number is expected for a single-node
MVP. Several rows measure distributed-systems concerns we've deliberately ruled out of scope. The
realistic MVP target is **8 / 10**: see [Step 4](#step-4-wrap-up-tradeoffs-score-roadmap).

---

## Step 1: Requirements and scope

### Functional requirements
| # | Requirement | Status |
|---|---|---|
| FR1 | Ingest application/platform logs over HTTP. JSON events are the contract; raw lines are best effort. | Done, hardened |
| FR2 | Aggregate per service per minute: volume, errors, error rate, p95 latency | Done |
| FR3 | Detect error-rate and latency anomalies with statistical + ML logic | Done; sensitivity gap (see 3.2) |
| FR4 | When thresholds are breached, send a simulated, signed webhook alert without alert storms | Done; delivery not durable (see 3.3) |
| FR5 | Visualise health trends: dashboard + read API | Done; expensive (see 3.4) |
| FR6 | Generate sample/live data with injected incidents for demos and tests | Done |

**Out of scope for the MVP:** multi-tenancy, authN/authZ, full-text log search, log archival,
multi-node HA, configurable alert routing (per-team channels), and user-defined alert rules.

### Non-functional requirements (proposed; the reviewer should confirm)
| Concern | Target | Rationale |
|---|---|---|
| Scale | 20 services, **100 events/s average, 500/s peak** | A realistic mid-size app emitting one log per request |
| Ingest latency | p95 < 500 ms for a 5k-event batch | Shippers send batches; a slow ingest causes backpressure upstream |
| Time-to-alert | ≤ 2 min after the first bad minute closes | Minute buckets + skipping the open minute put the floor at about 1–2 min |
| Availability | Single node, best effort (no SLA) | MVP; a restart is the recovery plan |
| Durability | RPO = last committed request; RTO = process restart | SQLite WAL; ingest is one transaction per request |
| Consistency | Strong (single writer) | SQLite serialises writes |
| Security | Signed webhooks only. No API auth (gap). | MVP |

### Back-of-the-envelope estimates
* **Volume:** 100 ev/s × 86,400 s ≈ **8.6 M events/day**. Peak is 500 ev/s.
* **Storage:** measured **≈275 bytes/row** including indexes → 8.6 M × 275 B ≈ **2.4 GB/day**, or
  ≈ **17 GB for 7-day retention**. That's fine on one disk, but there's **no retention job yet**,
  so growth is unbounded.
* **Ingest capacity (measured):** 31.7k events/s in-process (parse + validate + dedup + insert) is
  about **60× peak**. Ingest is not the bottleneck.
* **Detection cost (measured):** 3.0 s per run at 428k events/day (4 services, 5,760 buckets).
  Detection re-reads **all raw logs for 24 h** on every run, so cost grows linearly with volume.
  At the 8.6 M/day target that's roughly **60 s per run** (a linear extrapolation, not measured).
  **Detection is the bottleneck.**
* **Read path (measured cost):** each dashboard poll re-scores twice (`/services` and
  `/metrics/timeseries`). At 428k events/day that's about **6 s of CPU every 10 s per open tab**.
  At the target scale it can't keep up.

**Conclusion:** the current design comfortably fits **about 0.5 M events/day**, which covers the demo
and a small app. Reaching the stated target needs **incremental per-minute rollups** (see 3.2/3.4),
not a new database.

---

## Step 2: High-level design

![components](diagrams/components.png)

The system is a **modular monolith**: one FastAPI process, one SQLite file, no external
infrastructure. Every block that a large design would add (queue, cache, load balancer) is
replaced by an in-process equivalent until a measured bottleneck justifies it.

### API contract (summary; full detail at `/docs`)
| Method | Path | Purpose | Errors |
|---|---|---|---|
| POST | `/ingest?detect=async\|sync\|off` | Write path: events in, partial-success report out | 400, 413, 415, 422, 503 |
| POST | `/detect` | Force a detection run | none |
| GET | `/services`, `/metrics/timeseries`, `/anomalies`, `/alerts` | Read path for the dashboard and integrations | 422 (bad query) |
| POST/GET | `/webhook/sink`, `/webhook/inbox` | Simulated receiver (verifies the HMAC) | 401 |
| POST | `/simulate`, `/admin/reset` | Demo only. **Must not ship unauthenticated.** | none |

### Data model

![data model](diagrams/data-model.png)

* `logs` → `anomalies` is **implicit**: an anomaly aggregates about 50–100 log rows by
  (service, minute). There's no FK, by design.
* `anomalies` → `alerts` is 1 : 0..n (0..1 in practice). The FK is declared but **not enforced**,
  because `PRAGMA foreign_keys` is off.
* `alerts` → `webhook_inbox` is linked only through `payload.anomaly_id`.
* Uniqueness does the correctness work: `logs.event_hash` (idempotent ingest) and
  `anomalies(service, bucket_start)` (never double-alert).

**Storage choice:** SQLite, because it's free, needs no setup, and handles the 0.5 M/day scale
easily. Only `db.py`/`ingest.py`/`pipeline.py` issue SQL. The migration path is Postgres (same
schema, plus `BRIN(ts)` and time partitioning), and it's only needed past a single writer or about
50 GB.

---

## Step 3: Deep dives (end-to-end flow and the risky components)

![ingest to alert](diagrams/ingest-to-alert.png)

### 3.1 Ingestion: hardened in round 1
The body is streamed with a hard size cap. Decoding, validation and the insert run in a worker
thread, so the event loop never blocks. Validation is per event with partial success. Timestamps
are required and must fall in the window [now − 7 d, now + 5 min]. Dedup uses `event_id`, or else
a hash of the original event. Each request is one transaction, and a locked DB returns
`503 + Retry-After`. Details and known limits are in the README's *Ingestion API* section.

### 3.2 Detection: the next component to fix
How it works: dense per-minute buckets; a rolling baseline built from the last 30 **non-anomalous**
minutes; an error spike needs **z ≥ 3.5 AND binomial p < 1e-4 AND rate ≥ 5%**; latency needs
z ≥ 3.5 and p95 ≥ 300 ms; IsolationForest only corroborates.

| Issue | Impact | Proposed fix |
|---|---|---|
| Full recompute over 24 h of raw logs every run | Linear cost; the dominant bottleneck (see Step 1) | `metrics_minute` rollup table, written when a minute closes; detection reads rollups only |
| IsolationForest refit every run, per service | CPU cost; scores can shift between runs | Fit on a schedule (e.g. hourly) and keep the model in memory |
| Small services are under-detected (inventory: 12% errors at about 40 req/min is caught in only some runs) | Missed incidents on low-traffic services | Evaluate over a sliding 2–3 minute window when one minute has too few requests |
| Late events for an already-scored minute | No re-evaluation | Accept as a documented limit, or re-score minutes touched by late data |
| No "service went silent" signal | A crashed service looks *healthy* (0 errors) | Volume-drop rule vs baseline |
| No seasonality | Daily peaks steeper than a 30-min window can alert | Out of MVP scope; document |

### 3.3 Alert management
| Issue | Impact | Proposed fix |
|---|---|---|
| Delivery happens inline, and a failed alert is **never retried** (the anomaly row already exists) | A receiver outage = **lost pages** | **Transactional outbox**: write the alert as `pending` in the same transaction as the anomaly; a retry loop delivers with backoff until `delivered` or `dead` |
| Retries `sleep` inside the detection thread | One slow receiver delays all detection | Outbox worker separate from detection |
| `/webhook/sink` is `async` but writes SQLite synchronously | Small event-loop stalls | Make it sync (threadpool) |
| Default HMAC secret | Spoofable alerts if deployed as-is | Refuse to start with the default secret outside demo mode |

### 3.4 Read path / dashboard
Every poll re-runs scoring. Serving charts from the stored rollup and `anomalies` tables (fix 3.2)
makes reads cheap SQL. That's the "cache for read-heavy paths" row, achieved without Redis.

---

## Step 4: Wrap up (tradeoffs, score, roadmap)

### Quick Diagnostic (honest)
| # | Row | Pass? | Fix |
|---|---|---|---|
| 1 | Functional and non-functional requirements listed | **Yes** (this doc) | Reviewer to confirm the targets in Step 1 |
| 2 | QPS and storage estimate | **Yes** (measured + extrapolated) | Re-measure after the rollups land |
| 3 | Every component redundant | **No** (single process, single file) | **Accepted for the MVP.** Path: stateless API replicas + Postgres primary/replica |
| 4 | Database scaling strategy defined | **No** (no retention or rollups) | Rollup table + 7-day retention job; Postgres migration path documented above |
| 5 | Cache for read-heavy paths | **No** (dashboard recomputes) | Serve reads from rollups/anomalies (3.4) |
| 6 | Async paths use queues | **Partial → No** (in-process background task, not durable) | Alert outbox table (3.3). An external queue isn't justified at this scale. |
| 7 | Monitoring and alerting plan | **No** (the watchdog doesn't watch itself) | `/metrics` with ingest rate, rejects, detection duration, alert failures; `/health` → liveness + readiness |
| 8 | Deployment strategy defined | **No** | Dockerfile + `docker compose up`; single-node rolling restart (ingest is retry-safe because it's idempotent) |

**Score now: 2/8 → 3/10. After the roadmap below: 7/8 → 9/10**, with row 3 (redundancy)
deliberately left out of the MVP.

### Recommended order (component by component)
1. **Detection:** rollup table, sliding-window evaluation for small services, volume-drop signal.
   This fixes the bottleneck and the sensitivity gap. *(Rows 4, 5)*
2. **Alert management:** transactional outbox with retry worker; secret hardening. *(Row 6)*
3. **Read path:** dashboard reads rollups; retention job. *(Rows 4, 5)*
4. **Operations:** `/metrics` self-monitoring, readiness check, Dockerfile. *(Rows 7, 8)*

### Key tradeoffs we've made on purpose
* **Monolith + SQLite over services + Postgres/Kafka:** fewer failure modes, and it's measurably
  enough for ~0.5 M events/day. We give up horizontal scale and HA.
* **Statistical tests first, ML second:** explainable alerts with p-values beat a black-box
  score for on-call trust. IsolationForest is kept as corroboration and for multivariate cases.
* **Log-time (not wall-clock) cooldown and lookback:** replayed files behave like live traffic.
  The cost is that it depends on sane timestamps, which round 1's timestamp window now guarantees.
* **Rejecting events without timestamps** instead of stamping "now": we lose some data, but
  backfills can't fake spikes.
