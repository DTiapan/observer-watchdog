"""Live demo: stream synthetic logs to a running Observer API in near-real time.

    python scripts/stream_logs.py --api http://localhost:8000 --incident-after 120

Every --interval seconds it generates the logs for the elapsed slice and POSTs them to /ingest.
After --incident-after seconds a payments outage starts (35% errors for --incident-minutes),
so you can watch the dashboard turn red and an alert fire. Ctrl+C to stop.
"""
from __future__ import annotations

import argparse
import os
import sys
import time

import httpx

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.simulator import Incident, generate  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--interval", type=float, default=5.0)
    ap.add_argument("--warmup-minutes", type=int, default=30,
                    help="backfill this much healthy history first so the baseline exists")
    ap.add_argument("--incident-after", type=float, default=120, help="seconds; negative disables")
    ap.add_argument("--incident-minutes", type=float, default=4)
    a = ap.parse_args()

    t0 = time.time()
    start_offset = a.warmup_minutes * 60
    gen_start = t0 - start_offset
    incidents = []
    if a.incident_after >= 0:
        incidents.append(Incident("payments", (start_offset + a.incident_after) / 60, a.incident_minutes,
                                  error_rate=0.35, latency_multiplier=2.0,
                                  message="DB connection pool exhausted (timeout=5000ms)", label="live outage"))
    client = httpx.Client(base_url=a.api, timeout=60)
    cursor = gen_start
    print(f"backfilling {a.warmup_minutes} min of healthy history ...")
    seed = 0
    while True:
        now = time.time()
        lines = generate(cursor, now, incidents, seed=seed, origin_ts=gen_start) if now > cursor else []
        seed += 1
        r = client.post("/ingest", params={"detect": "sync"},
                        json={"lines": lines, "default_service": "api-gateway"})
        if r.status_code == 422:  # e.g. an empty slice; nothing to report
            time.sleep(a.interval)
            continue
        r.raise_for_status()
        body = r.json()
        det = body.get("detection") if isinstance(body.get("detection"), dict) else {}
        sent = [x for x in det.get("alerts", []) if x["status"] == "delivered"]
        phase = "INCIDENT" if incidents and incidents[0].start_offset_min * 60 <= now - gen_start < \
            (incidents[0].start_offset_min + incidents[0].duration_min) * 60 else "normal"
        print(f"{time.strftime('%H:%M:%S')} [{phase}] sent {body['accepted']} lines, "
              f"new anomalies {len(det.get('new_anomalies', []))}, alerts sent {len(sent)}")
        cursor = now
        time.sleep(a.interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
