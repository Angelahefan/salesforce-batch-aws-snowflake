"""Deterministic business-scenario simulator (architecture §3.1, §4.3).

Seed population straddles `initial_load_cutoff`: old records, old records
modified after the cutoff, new children of old parents. Seeding creates
pre-existing source state and emits NO CDC events (that is what the initial
snapshot is for). Each logical daily run mutates state and appends canonical
CDC events to an outbox in the same SQLite transaction; rerunning the same
logical date is a no-op returning the original events.
"""

from __future__ import annotations

import hashlib
import json
import random
import sqlite3
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from ingestion.events import CdcEvent, ChangeType, format_ts

SCENARIO_VERSION = "v1"
SOURCE = "simulator"
STAGES = [
    "Prospecting",
    "Qualification",
    "Proposal",
    "Negotiation",
    "Closed Won",
    "Closed Lost",
]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS entity (
    object_name TEXT NOT NULL,
    record_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    system_modstamp TEXT NOT NULL,
    created_date TEXT NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (object_name, record_id)
);
CREATE TABLE IF NOT EXISTS outbox (
    event_key TEXT PRIMARY KEY,
    replay_id INTEGER NOT NULL UNIQUE,
    object_name TEXT NOT NULL,
    record_id TEXT NOT NULL,
    logical_date TEXT NOT NULL,
    envelope TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS run_log (
    logical_date TEXT PRIMARY KEY,
    event_count INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


def _seed_rng(*parts: str) -> random.Random:
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
    return random.Random(int(digest[:16], 16))


def _account(rid, name, industry, created, modstamp, deleted=False):
    return {
        "id": rid, "name": name, "industry": industry,
        "billing_country": "Australia", "annual_revenue": 1_000_000.0,
        "customer_segment": "Enterprise",
        "created_date": created, "system_modstamp": modstamp,
        "is_deleted": deleted,
    }


def _contact(rid, account_id, first, title, created, modstamp, deleted=False):
    return {
        "id": rid, "account_id": account_id, "first_name": first,
        "last_name": "Example", "email": f"{rid.lower()}@example.test",
        "title": title, "created_date": created,
        "system_modstamp": modstamp, "is_deleted": deleted,
    }


def _opportunity(rid, account_id, name, stage, amount, created, modstamp):
    prob = {"Prospecting": 10, "Qualification": 25, "Proposal": 50,
            "Negotiation": 75, "Closed Won": 100, "Closed Lost": 0}[stage]
    return {
        "id": rid, "account_id": account_id, "owner_id": "U001",
        "name": name, "stage_name": stage, "amount": float(amount),
        "probability": float(prob), "close_date": "2026-09-30",
        "is_closed": stage.startswith("Closed"),
        "is_won": stage == "Closed Won",
        "created_date": created, "system_modstamp": modstamp,
        "is_deleted": False,
    }


def _line_item(rid, opp_id, product, qty, price, created, modstamp):
    return {
        "id": rid, "opportunity_id": opp_id, "product_name": product,
        "quantity": float(qty), "unit_price": float(price),
        "total_price": float(qty) * float(price),
        "created_date": created, "system_modstamp": modstamp,
        "is_deleted": False,
    }


def seed_population() -> dict[str, list[dict[str, Any]]]:
    """Fixed population straddling the default 2026-06-01 cutoff."""
    return {
        "Account": [
            # Old parent, untouched since before cutoff -> closure only.
            _account("ACC-OLD-001", "Old Parent Pty", "Manufacturing",
                     "2024-02-01T00:00:00Z", "2026-03-01T00:00:00Z"),
            # Created long ago, modified after cutoff -> CUTOFF.
            _account("ACC-OLD-UPDATED", "Renewed Industries", "Healthcare",
                     "2023-05-01T00:00:00Z", "2026-07-01T00:00:00Z"),
            _account("ACC-NEW-001", "June Ventures", "Technology",
                     "2026-06-15T00:00:00Z", "2026-06-15T00:00:00Z"),
            # Out of scope entirely (old, no in-scope children).
            _account("ACC-OUT-001", "Dormant Co", "Retail",
                     "2022-01-01T00:00:00Z", "2026-05-01T00:00:00Z"),
        ],
        "Contact": [
            _contact("CON-OLD-001", "ACC-OLD-001", "Olivia", "Manager",
                     "2024-03-01T00:00:00Z", "2026-04-01T00:00:00Z"),
            # New child of old parent -> pulls ACC-OLD-001 into closure.
            _contact("CON-NEW-001", "ACC-OLD-001", "Nina", "Director",
                     "2026-06-20T00:00:00Z", "2026-06-20T00:00:00Z"),
            _contact("CON-DEL-001", "ACC-NEW-001", "Dan", "Analyst",
                     "2026-06-16T00:00:00Z", "2026-06-16T00:00:00Z"),
            _contact("CON-TITLE-001", "ACC-OLD-UPDATED", "Tess", "Manager",
                     "2025-01-01T00:00:00Z", "2026-07-02T00:00:00Z"),
            # Already deleted before bootstrap; a daily run undeletes it.
            _contact("CON-DELETED-SEED", "ACC-NEW-001", "Uma", "Consultant",
                     "2026-06-10T00:00:00Z", "2026-06-25T00:00:00Z",
                     deleted=True),
        ],
        "Opportunity": [
            _opportunity("OPP-NEW-001", "ACC-OLD-001", "June Deal",
                         "Prospecting", 50_000,
                         "2026-06-18T00:00:00Z", "2026-06-18T00:00:00Z"),
            _opportunity("OPP-OLD-UPDATED", "ACC-OLD-UPDATED", "Renewal",
                         "Proposal", 120_000,
                         "2025-11-01T00:00:00Z", "2026-07-03T00:00:00Z"),
            _opportunity("OPP-OUT-001", "ACC-OUT-001", "Stale Deal",
                         "Negotiation", 10_000,
                         "2025-01-01T00:00:00Z", "2026-05-15T00:00:00Z"),
        ],
        "OpportunityLineItem": [
            _line_item("OLI-NEW-001", "OPP-NEW-001", "Platform", 2, 25_000,
                       "2026-06-18T00:00:00Z", "2026-06-18T00:00:00Z"),
            _line_item("OLI-OUT-001", "OPP-OUT-001", "Legacy", 1, 10_000,
                       "2025-01-02T00:00:00Z", "2026-05-15T00:00:00Z"),
        ],
    }


class Simulator:
    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(_SCHEMA)

    def close(self) -> None:
        self.conn.close()

    # -- state access -----------------------------------------------------
    def entities(self, object_name: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT object_name, payload FROM entity"
        params: tuple = ()
        if object_name:
            sql += " WHERE object_name = ?"
            params = (object_name,)
        sql += " ORDER BY object_name, record_id"
        return [
            {"object_name": r["object_name"], **json.loads(r["payload"])}
            for r in self.conn.execute(sql, params)
        ]

    def get(self, object_name: str, record_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT payload FROM entity WHERE object_name=? AND record_id=?",
            (object_name, record_id),
        ).fetchone()
        return json.loads(row["payload"]) if row else None

    def outbox_events(self, object_name: str | None = None) -> list[CdcEvent]:
        sql = "SELECT envelope FROM outbox"
        params: tuple = ()
        if object_name:
            sql += " WHERE object_name = ?"
            params = (object_name,)
        sql += " ORDER BY replay_id"
        return [
            CdcEvent.from_row(json.loads(r["envelope"]))
            for r in self.conn.execute(sql, params)
        ]

    # -- seed -------------------------------------------------------------
    def seed(self, as_of: date) -> int:
        """Insert pre-existing source state once; emits no CDC events."""
        if self.conn.execute("SELECT COUNT(*) FROM entity").fetchone()[0]:
            return 0
        count = 0
        with self.conn:
            for object_name, rows in seed_population().items():
                for row in rows:
                    self._put(object_name, row)
                    count += 1
            self.conn.execute(
                "INSERT OR REPLACE INTO meta VALUES ('seeded_as_of', ?)",
                (as_of.isoformat(),),
            )
        return count

    def _put(self, object_name: str, row: dict[str, Any]) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO entity VALUES (?,?,?,?,?,?)",
            (object_name, row["id"], json.dumps(row, sort_keys=True),
             row["system_modstamp"], row["created_date"],
             int(bool(row.get("is_deleted")))),
        )

    # -- daily run --------------------------------------------------------
    def run_day(
        self, logical_date: date, _fail_after_mutations: bool = False
    ) -> list[CdcEvent]:
        """Apply one logical day of mutations + outbox events atomically.

        Rerunning the same logical date returns the original events and
        creates nothing new.
        """
        existing = self.conn.execute(
            "SELECT envelope FROM outbox WHERE logical_date=? ORDER BY replay_id",
            (logical_date.isoformat(),),
        ).fetchall()
        if existing or self.conn.execute(
            "SELECT 1 FROM run_log WHERE logical_date=?",
            (logical_date.isoformat(),),
        ).fetchone():
            return [CdcEvent.from_row(json.loads(r["envelope"])) for r in existing]

        rng = _seed_rng(logical_date.isoformat(), SCENARIO_VERSION)
        day_start = datetime.combine(logical_date, time(1, 0), UTC)
        events: list[CdcEvent] = []
        counters = self._counters()

        def emit(object_name, row, change, changed, payload=None):
            counters["seq"] += 1
            counters["replay"] += 1
            commit = format_ts(day_start + timedelta(minutes=counters["seq"]))
            event = CdcEvent(
                source=SOURCE, object_name=object_name, record_id=row["id"],
                change_type=change, commit_timestamp=commit,
                sequence_number=counters["seq"],
                changed_fields=tuple(changed), replay_id=counters["replay"],
                payload=payload if payload is not None else dict(row),
            )
            events.append(event)
            return commit

        with self.conn:  # one transaction: state + outbox + run_log
            stamp = lambda: format_ts(
                day_start + timedelta(minutes=counters["seq"] + 1)
            )
            # 1. Opportunity stage progression (multi-step over days).
            opp = self._pick_active("Opportunity", rng, stage_not_closed=True)
            if opp:
                idx = STAGES.index(opp["stage_name"])
                opp["stage_name"] = STAGES[min(idx + 1, len(STAGES) - 2)]
                opp["probability"] = float(
                    {"Qualification": 25, "Proposal": 50,
                     "Negotiation": 75, "Closed Won": 100}.get(
                        opp["stage_name"], opp["probability"]))
                opp["is_closed"] = opp["stage_name"].startswith("Closed")
                opp["is_won"] = opp["stage_name"] == "Closed Won"
                opp["system_modstamp"] = stamp()
                self._put("Opportunity", opp)
                emit("Opportunity", opp, ChangeType.UPDATE,
                     ["stage_name", "probability", "system_modstamp"])
            # 2. Amount correction on another opportunity.
            opp2 = self._pick_active("Opportunity", rng, exclude=opp)
            if opp2:
                opp2["amount"] = round(opp2["amount"] * 1.05, 2)
                opp2["system_modstamp"] = stamp()
                self._put("Opportunity", opp2)
                emit("Opportunity", opp2, ChangeType.UPDATE,
                     ["amount", "system_modstamp"])
            # 3. Account rename.
            acc = self._pick_active("Account", rng)
            if acc:
                acc["name"] = acc["name"] + " Group"
                acc["system_modstamp"] = stamp()
                self._put("Account", acc)
                emit("Account", acc, ChangeType.UPDATE,
                     ["name", "system_modstamp"])
            # 4. Contact title change.
            con = self._pick_active("Contact", rng)
            if con:
                con["title"] = "Senior " + con["title"].removeprefix("Senior ")
                con["system_modstamp"] = stamp()
                self._put("Contact", con)
                emit("Contact", con, ChangeType.UPDATE,
                     ["title", "system_modstamp"])
            # 5. New account + contact + opportunity + line item.
            suffix = logical_date.strftime("%Y%m%d")
            new_acc = _account(f"ACC-{suffix}", f"Daily {suffix} Pty",
                               "Technology", stamp(), stamp())
            self._put("Account", new_acc)
            emit("Account", new_acc, ChangeType.CREATE, list(new_acc))
            new_con = _contact(f"CON-{suffix}", new_acc["id"], "Dee",
                               "Manager", stamp(), stamp())
            self._put("Contact", new_con)
            emit("Contact", new_con, ChangeType.CREATE, list(new_con))
            new_opp = _opportunity(f"OPP-{suffix}", new_acc["id"],
                                   f"Deal {suffix}", "Prospecting",
                                   rng.randint(10_000, 250_000),
                                   stamp(), stamp())
            self._put("Opportunity", new_opp)
            emit("Opportunity", new_opp, ChangeType.CREATE, list(new_opp))
            new_oli = _line_item(f"OLI-{suffix}", new_opp["id"], "Platform",
                                 rng.randint(1, 5), rng.randint(1_000, 20_000),
                                 stamp(), stamp())
            self._put("OpportunityLineItem", new_oli)
            emit("OpportunityLineItem", new_oli, ChangeType.CREATE,
                 list(new_oli))
            # 6. Delete an existing contact (departure).
            victim = self.get("Contact", "CON-DEL-001")
            if victim and not victim["is_deleted"]:
                victim["is_deleted"] = True
                victim["system_modstamp"] = stamp()
                self._put("Contact", victim)
                emit("Contact", victim, ChangeType.DELETE,
                     ["is_deleted", "system_modstamp"],
                     payload={"id": victim["id"], "is_deleted": True,
                              "system_modstamp": victim["system_modstamp"]})
            # 7. Undelete a previously deleted contact (reactivation).
            deleted = [r for r in self.entities("Contact") if r["is_deleted"]
                       and r["id"] != "CON-DEL-001"]
            if deleted:
                back = {k: v for k, v in deleted[0].items()
                        if k != "object_name"}
                back["is_deleted"] = False
                back["system_modstamp"] = stamp()
                self._put("Contact", back)
                emit("Contact", back, ChangeType.UNDELETE,
                     ["is_deleted", "system_modstamp"])

            if _fail_after_mutations:
                raise RuntimeError("injected crash after mutations")

            for event in events:
                self.conn.execute(
                    "INSERT INTO outbox VALUES (?,?,?,?,?,?)",
                    (event.event_key, event.replay_id, event.object_name,
                     event.record_id, logical_date.isoformat(),
                     json.dumps(event.to_row(), sort_keys=True)),
                )
            self.conn.execute(
                "INSERT INTO run_log VALUES (?,?)",
                (logical_date.isoformat(), len(events)),
            )
            self.conn.execute(
                "INSERT OR REPLACE INTO meta VALUES ('seq', ?)",
                (str(counters["seq"]),))
            self.conn.execute(
                "INSERT OR REPLACE INTO meta VALUES ('replay', ?)",
                (str(counters["replay"]),))
        return events

    def _counters(self) -> dict[str, int]:
        rows = dict(self.conn.execute("SELECT key, value FROM meta"))
        return {"seq": int(rows.get("seq", 0)),
                "replay": int(rows.get("replay", 0))}

    def _pick_active(self, object_name, rng, exclude=None,
                     stage_not_closed=False):
        rows = [r for r in self.entities(object_name) if not r["is_deleted"]]
        if stage_not_closed:
            rows = [r for r in rows
                    if not r.get("stage_name", "").startswith("Closed")]
        if exclude:
            rows = [r for r in rows if r["id"] != exclude["id"]]
        if not rows:
            return None
        chosen = rng.choice(rows)
        return {k: v for k, v in chosen.items() if k != "object_name"}
