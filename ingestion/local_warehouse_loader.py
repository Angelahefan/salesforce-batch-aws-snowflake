"""Load Phase 1 Parquet outputs into DuckDB raw tables (Phase 2).

Mirrors Snowflake RAW.INITIAL_SNAPSHOT / RAW.CDC_EVENTS logical schema.
Append-only semantics locally: full refresh of raw from immutable landing
files; dedup happens in dbt Silver by event_key.
"""
import os
from pathlib import Path

import duckdb


def warehouse_path():
    return Path(os.getenv("LOCAL_WAREHOUSE_PATH",
                          str(Path(__file__).resolve().parents[1] / "data" / "warehouse.duckdb")))


def landing_root():
    return Path(os.getenv("LOCAL_LANDING_ROOT", "local_landing"))


def _load(con, table, pattern):
    glob = pattern.replace("'", "''")
    con.execute(f"""
        create or replace table raw.{table} as
        select *, current_timestamp as ingested_at
        from read_parquet('{glob}', union_by_name=true, hive_partitioning=false)
    """)
    return con.execute(f"select count(*) from raw.{table}").fetchone()[0]


def load_local_raw(root=None):
    root = Path(root) if root else landing_root()
    path = warehouse_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    try:
        con.execute("create schema if not exists raw")
        loaded = {
            "raw_initial_snapshot": _load(
                con, "raw_initial_snapshot",
                str(root / "bootstrap" / "**" / "*.parquet")),
            "raw_cdc_events": _load(
                con, "raw_cdc_events",
                str(root / "landing" / "**" / "*.parquet")),
        }
    finally:
        con.close()
    return loaded


if __name__ == "__main__":
    print(load_local_raw())
