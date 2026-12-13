"""Send a log file to the Observer API in batches (the API caps each request).

    python scripts/ingest_file.py data/sample.log --default-service api-gateway

Safe to re-run: ingestion is idempotent, so a retried or repeated batch is counted as duplicates.
"""
from __future__ import annotations

import argparse
import time

import httpx


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("path")
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--default-service", default="unknown")
    ap.add_argument("--batch", type=int, default=5000)
    a = ap.parse_args()

    with open(a.path, encoding="utf-8", errors="replace") as f:
        lines = [line.rstrip("\n") for line in f if line.strip()]
    totals = {"accepted": 0, "duplicates": 0, "rejected": 0}
    with httpx.Client(base_url=a.api, timeout=120) as client:
        for i in range(0, len(lines), a.batch):
            chunk = lines[i:i + a.batch]
            last = i + a.batch >= len(lines)
            for attempt in range(1, 4):  # retry on 503 / network errors; duplicates make this safe
                try:
                    r = client.post("/ingest", params={"detect": "sync" if last else "off"},
                                    json={"lines": chunk, "default_service": a.default_service})
                    if r.status_code != 503:
                        break
                except httpx.HTTPError as exc:
                    print(f"  batch {i // a.batch}: {exc}, retrying")
                time.sleep(2 * attempt)
            body = r.json()
            if r.status_code >= 400 and "accepted" not in body:
                raise SystemExit(f"batch {i // a.batch} failed: HTTP {r.status_code} {body.get('detail')}")
            for k in totals:
                totals[k] += body.get(k, 0)
            print(f"batch {i // a.batch}: HTTP {r.status_code} accepted={body['accepted']} "
                  f"duplicates={body['duplicates']} rejected={body['rejected']}")
    det = body.get("detection")
    print(f"total: {totals}")
    if isinstance(det, dict):
        print(f"detection: {len(det.get('new_anomalies', []))} new anomalies, "
              f"{sum(1 for x in det.get('alerts', []) if x['status'] == 'delivered')} alerts delivered")


if __name__ == "__main__":
    main()
