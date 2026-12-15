"""CLI: python -m salesforce_simulator seed --as-of YYYY-MM-DD
        python -m salesforce_simulator run --date YYYY-MM-DD
State DB path from SIMULATOR_DB_PATH (default state/simulator.db).
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import date

from salesforce_simulator.scenarios import Simulator


def main() -> int:
    parser = argparse.ArgumentParser(prog="salesforce_simulator")
    sub = parser.add_subparsers(dest="command", required=True)
    seed = sub.add_parser("seed")
    seed.add_argument("--as-of", required=True)
    run = sub.add_parser("run")
    run.add_argument("--date", required=True)
    args = parser.parse_args()

    sim = Simulator(os.getenv("SIMULATOR_DB_PATH", "state/simulator.db"))
    try:
        if args.command == "seed":
            count = sim.seed(date.fromisoformat(args.as_of))
            print(json.dumps({"seeded_entities": count}))
        else:
            events = sim.run_day(date.fromisoformat(args.date))
            print(json.dumps({
                "logical_date": args.date,
                "events": len(events),
                "event_keys": [e.event_key for e in events],
            }))
    finally:
        sim.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
