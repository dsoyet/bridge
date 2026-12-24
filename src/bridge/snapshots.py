"""Authoritative account/position views and asynchronous last-good SQLite storage."""

import json
import os
import sqlite3
from contextlib import closing
from dataclasses import fields
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from math import isfinite
from pathlib import Path
from threading import Condition, Thread
from time import monotonic

TABLES = {"accounts": ("account_initialized", "vt_accountid"),
          "positions": ("positions_initialized", "vt_positionid")}
SAFE_EXTRA = {"position_side", "available_status", "actual_equity_usd", "position_mode", "option_value", "equity"}
VERSION = 1


def utc_now():
    return datetime.now(timezone.utc)


def public_value(value):
    if isinstance(value, Enum):
        return {"name": value.name, "value": public_value(value.value)}
    if isinstance(value, float):
        return value if isfinite(value) else None
    if isinstance(value, Decimal):
        return format(value, "f") if value.is_finite() else None
    if isinstance(value, (bool, int, str)) or value is None:
        return value
    return None


def snapshot_record(record, table):
    fields_by_name = {field.name for field in fields(record)} - {"extra"}
    keys = fields_by_name | {
        TABLES[table][1], "vt_symbol", "source_account", "source_market", "source_currency", "available",
    }
    row = {key: public_value(getattr(record, key)) for key in keys if hasattr(record, key)}
    if isinstance(getattr(record, "extra", None), dict):
        row["extra"] = {key: public_value(record.extra[key]) for key in SAFE_EXTRA & record.extra.keys()}
    return row


class SnapshotStore:
    def __init__(self, path, status, log):
        self.path = Path(path)
        self.status = status
        self.log = log
        self.condition = Condition()
        self.pending = {}
        self.saved = {}
        self.live = {}
        self.tokens = {}
        self.last_failure = {}
        self.sequence = 0
        self.closing = False
        self.health = "initializing"
        self.worker = Thread(target=self._run, name="oms-snapshots", daemon=True)
        self.worker.start()

    def close(self):
        with self.condition:
            self.closing = True
            self.condition.notify()
        self.worker.join(timeout=6)

    def begin(self, name, table):
        epoch, _ = self.status.snapshot_evidence(name)
        with self.condition:
            self.sequence += 1
            token = (epoch, self.sequence)
            self.tokens[name, table] = token
            return token

    def is_current(self, name, table, token):
        epoch, _ = self.status.snapshot_evidence(name)
        with self.condition:
            return token[0] == epoch and self.tokens.get((name, table)) == token

    def fail(self, name, table, token):
        if not self.is_current(name, table, token):
            return
        key = name, table
        now = monotonic()
        with self.condition:
            if now - self.last_failure.get(key, -60) < 60:
                return
            self.last_failure[key] = now
        if self.is_current(name, table, token):
            self.log.warning("OMS synchronization incomplete gateway={} table={}", name, table)

    def complete(self, name, table, token, records, trading_day=None):
        epoch, status = self.status.snapshot_evidence(name)
        key = (name, table)
        with self.condition:
            if token != self.tokens.get(key) or token[0] != epoch or not status["authenticated"]:
                return False
            identity = TABLES[table][1]
            if (not records and table == "accounts") or any(
                row.get("gateway_name") != name or not row.get(identity) for row in records
            ):
                return False
            items = sorted(records, key=lambda row: row[identity])
            previous = self.live.get(key)
            if (previous and previous["generation"] == epoch and previous["items"] == items
                    and previous["trading_day"] == trading_day and self.health != "write_failed"):
                self.live[key] = {**previous, "confirmed": token, "confirmed_at": utc_now().isoformat()}
                return True
            observed_at = utc_now().isoformat()
            entry = {
                "generation": epoch, "revision": token[1], "kind": status["kind"],
                "data_at": observed_at, "confirmed_at": observed_at, "trading_day": trading_day,
                "items": items, "confirmed": token,
            }
            self.live[key] = entry
            self.pending[key] = entry
            self.condition.notify()
            return True

    def delta(self, name, table, record):
        # Continuous native streams may mutate a complete baseline in the same session.
        epoch, status = self.status.snapshot_evidence(name)
        key = (name, table)
        with self.condition:
            previous = self.live.get(key)
            if (not previous or previous["generation"] != epoch or not status["authenticated"]
                    or self.tokens.get(key) != previous["confirmed"]):
                return
            identity = TABLES[table][1]
            rows = {row[identity]: row for row in previous["items"]}
            if table == "positions" and not float(record.get("volume") or 0):
                rows.pop(record[identity], None)
            else:
                rows[record[identity]] = record
            if list(rows.values()) == previous["items"]:
                return
            self.sequence += 1
            token = (epoch, self.sequence)
            self.tokens[key] = token
            self.complete(name, table, token, list(rows.values()), previous["trading_day"])

    def view(self, name, table, status=None):
        epoch, current = self.status.snapshot_evidence(name)
        status = current if status is None else status
        key = (name, table)
        with self.condition:
            live, saved = self.live.get(key), self.saved.get(key)
            if (live and live["generation"] == epoch and status["network"] and status["authenticated"]
                    and status["state"] in {"READY", "AUTHENTICATED_INITIALIZING"}
                    and status[TABLES[table][0]]
                    and self.tokens.get(key) == live["confirmed"]):
                age=(utc_now()-datetime.fromisoformat(live["confirmed_at"])).total_seconds()
                limit={"ib":240,"ctp":45,"sopt":45,"qmt":10,"binance_portfolio":45}.get(status["kind"])
                state="stale" if limit and not 0<=age<=limit else "live"
                entry=live
            elif saved:
                state, entry = "cached", saved
            else:
                state, entry = "unavailable", None
            published = saved and entry and saved["revision"] == entry["revision"] and saved["data_at"] == entry["data_at"]
            return {
                "state": state, "gateway_status": status["state"], "sync_complete": entry is not None,
                "data_at": entry["data_at"] if entry else None,
                "confirmed_at": entry.get("confirmed_at", entry["data_at"]) if entry else None,
                "snapshot_at": saved["snapshot_at"] if published else None,
                "snapshot_age_seconds": (
                    max(0, (utc_now() - datetime.fromisoformat(saved["snapshot_at"])).total_seconds())
                    if published else None
                ),
                "trading_day": entry["trading_day"] if entry else None,
                "record_count": len(entry["items"]) if entry else None,
                "items": entry["items"] if entry else [],
            }

    def diagnostics(self):
        return {"state": self.health, "tables": {
            name: {table: {k: v for k, v in self.view(name, table).items() if k != "items"}
                   for table in TABLES}
            for name in self.status.rows
        }}

    def _run(self):
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
            os.close(fd)
            if os.name != "nt":
                self.path.chmod(0o600)
            with closing(sqlite3.connect(self.path, timeout=0.5)) as db:
                db_version = db.execute("PRAGMA user_version").fetchone()[0]
                if db_version not in (0, VERSION):
                    raise ValueError("unsupported schema")
                db.execute("""CREATE TABLE IF NOT EXISTS snapshot (
                    gateway TEXT NOT NULL, kind TEXT NOT NULL, table_name TEXT NOT NULL,
                    data_at TEXT NOT NULL, snapshot_at TEXT NOT NULL, trading_day TEXT,
                    row_count INTEGER NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (gateway, table_name)
                )""")
                db.execute(f"PRAGMA user_version={VERSION}")
                db.commit()
                self._load(db)
                while True:
                    with self.condition:
                        self.condition.wait_for(lambda: self.pending or self.closing)
                        if not self.pending:
                            return
                        # Collapse brief bursts without delaying orderly shutdown.
                        if not self.closing:
                            self.condition.wait_for(lambda: self.closing, timeout=0.25)
                        batch, self.pending = self.pending, {}
                    for key, entry in batch.items():
                        self._save(db, key, entry)
        except (OSError, sqlite3.Error, ValueError) as exc:
            self.health = "unavailable"
            self.log.warning("OMS snapshot store unavailable ({})", type(exc).__name__)

    def _load(self, db):
        loaded = {}
        for name, kind, table, data_at, snapshot_at, day, count, payload in db.execute(
            "SELECT gateway,kind,table_name,data_at,snapshot_at,trading_day,row_count,payload FROM snapshot"
        ):
            status = self.status.rows.get(name)
            if not status or kind != status["kind"] or table not in TABLES:
                continue
            try:
                rows = json.loads(payload)
                if not (isinstance(rows, list) and len(rows) == count
                        and (rows or table == "positions")
                        and all(isinstance(row, dict) and row.get("gateway_name") == name
                                and row.get(TABLES[table][1]) for row in rows)
                        and all(datetime.fromisoformat(ts).utcoffset() is not None
                                for ts in (data_at, snapshot_at))):
                    raise ValueError("invalid snapshot")
            except (ValueError, TypeError):
                self.log.warning("OMS snapshot rejected gateway={} table={}", name, table)
                continue
            loaded[name, table] = dict(kind=kind, data_at=data_at, snapshot_at=snapshot_at,
                                       trading_day=day, revision=-1, items=rows)
        with self.condition:
            self.saved.update(loaded)
            self.health = "ready"
        self.log.info("OMS snapshot store ready; loaded_tables={}", len(loaded))

    def _save(self, db, key, entry):
        name, table = key
        snapshot_at = utc_now().isoformat()
        try:
            with db:
                db.execute("""INSERT OR REPLACE INTO snapshot
                    (gateway,kind,table_name,data_at,snapshot_at,trading_day,row_count,payload)
                    VALUES (?,?,?,?,?,?,?,?)""", (
                    name, entry["kind"], table, entry["data_at"], snapshot_at,
                    entry["trading_day"], len(entry["items"]),
                    json.dumps(entry["items"], allow_nan=False, separators=(",", ":")),
                ))
        except (sqlite3.Error, ValueError) as exc:
            self.health = "write_failed"
            self.log.warning("OMS snapshot write failed gateway={} table={} error={}",
                             name, table, type(exc).__name__)
            return
        with self.condition:
            first = key not in self.saved
            self.saved[key] = {**entry, "snapshot_at": snapshot_at}
            self.health = "ready"
        if first:
            self.log.info("OMS snapshot saved gateway={} table={} count={} snapshot_at={}",
                          name, table, len(entry["items"]), snapshot_at)
