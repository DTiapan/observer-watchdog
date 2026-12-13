"""Write a sample log file with injected incidents.

    python scripts/generate_logs.py --minutes 180 --out data/sample.log
"""
from __future__ import annotations

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.simulator import default_incidents, generate  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--minutes", type=int, default=180)
    ap.add_argument("--out", default="data/sample.log")
    ap.add_argument("--no-incidents", action="store_true")
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    end = time.time()
    start = end - a.minutes * 60
    incidents = [] if a.no_incidents else default_incidents(a.minutes)
    lines = generate(start, end, incidents, seed=a.seed)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w") as f:
        f.write("\n".join(lines) + "\n")
    print(f"wrote {len(lines)} lines to {a.out}")
    for i in incidents:
        print(f"  incident: {i.label} ({i.service}) at +{i.start_offset_min:.0f}m for {i.duration_min:.0f}m")


if __name__ == "__main__":
    main()
