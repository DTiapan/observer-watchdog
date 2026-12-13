# Roadmap: deferred work

MVP guard (set by the reviewer at 1h41m): a change is built only if it serves one of these
requirements: parse logs, detect error spikes with AI logic, simulated webhook alert,
health-trend dashboard, free database, API-first, README and deck. Everything else lands here.

| Item | Why deferred |
|---|---|
| Plan Step 4 dashboard polish (AI-run history panel, per-anomaly AI drill-down) | The AI tile and source badges already show the AI layer; more UI isn't required. |
| Seasonal baselines (daily/weekly, e.g. STL) | Spike detection works on a 30-minute baseline; seasonality matters only for long-running production data. |
| API authentication / API keys | Not in the requirements; the demo runs locally. Required before any real exposure. |
| Postgres instead of SQLite | SQLite is the free database the brief asks for; `db.py` keeps the swap contained. |
| Multi-node / horizontal scaling (queue between ingest and detection) | Single node handles ~31k events/s; scale is not a requirement. |
| Text/NDJSON ingestion hardening beyond best effort | JSON is the primary contract and already covers "parse logs". |
| Real webhook receivers (Slack, PagerDuty adapters) | The brief asks for a simulated webhook, which the built-in sink and HMAC-signed POST cover. |
| AI prompt evaluation set (labelled incidents, accuracy tracking) | Valuable for trusting the AI, but the MVP only needs it to work with fallbacks. |
| Prompt caching / cheaper model routing for the AI layer | Calls are already gated to incident onsets (well under $1/day); cost tuning isn't required. |
| `ai_first` decision mode hardening | Built but not recommended for the demo; `hybrid` is the default. |
| Tighten AI-only alerts (higher confidence, stricter significance) and fix AI category mislabels | Reviewer accepted a few false alarms for the MVP; demo runs `rules_first` so the AI can't raise or mute pages. |
