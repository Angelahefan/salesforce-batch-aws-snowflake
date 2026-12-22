"""Phase 1 local demo: seed -> scoped snapshot -> two logical days -> extract.

Also loads the landed Parquet into DuckDB raw tables, so the README
flow (this script, then dbt build --target local from the repo root)
works end to end. No Snowflake here (Phase 4). Prints recon JSON.
"""

import json
import os
from datetime import date, timedelta
from pathlib import Path

from bootstrap.snapshot import reconcile_overlap, select_snapshot, write_snapshot
from ingestion.cdc_extract import extract_all
from ingestion.config import get_initial_load_cutoff
from ingestion.local_warehouse_loader import load_local_raw
from salesforce_simulator.database import default_db_path
from salesforce_simulator.scenarios import Simulator


def main() -> int:
    root = Path(os.getenv("LOCAL_LANDING_ROOT", "local_landing"))
    sim = Simulator(default_db_path())
    try:
        seeded = sim.seed(date(2026, 7, 5))
        cutoff = get_initial_load_cutoff()
        rows = select_snapshot(sim.entities(), cutoff)
        snapshot = write_snapshot(rows, root, cutoff, "2026-07-05T00:00:00Z")
        day1 = date(2026, 7, 6)
        events = sim.run_day(day1) + sim.run_day(day1 + timedelta(days=1))
        overlap = reconcile_overlap(rows, events, "2026-07-05T00:00:00Z")
        recon = extract_all(sim.outbox_events(), root,
                            root / "state" / "checkpoints",
                            day1 + timedelta(days=1))
        warehouse = load_local_raw(root=root)
        print(json.dumps({
            "seeded_entities": seeded,
            "warehouse": warehouse,
            "snapshot": snapshot,
            "buffered_events": overlap["buffered_event_count"],
            "active_records": len(overlap["active"]),
            "extract": recon,
        }, indent=2, default=str))
    finally:
        sim.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
