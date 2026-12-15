"""SQLite state location helper; schema lives in scenarios.Simulator."""

import os
from pathlib import Path


def default_db_path() -> Path:
    return Path(os.getenv("SIMULATOR_DB_PATH", "state/simulator.db"))
