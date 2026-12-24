"""Persistent OMS executions and authoritative active-order membership."""

import json
import sqlite3
from contextlib import closing
from copy import copy
from dataclasses import fields
from datetime import datetime
from decimal import Decimal
from enum import Enum
from threading import RLock
from time import monotonic

from vnpy.trader.constant import Direction, Exchange, Offset, OrderType, Status
from vnpy.trader.object import OrderData, TradeData


ENUMS = {"exchange": Exchange, "direction": Direction, "offset": Offset, "type": OrderType, "status": Status}
EXTRA = (
    "source_account",
    "source_market",
    "source_order",
    "order_ref",
    "perm_id",
    "native_symbol",
    "contract_id",
    "trading_day",
    "time_in_force",
    "commission",
    "valid_until",
)


def encode(item):
    result = {}
    for key in [*(field.name for field in fields(item) if field.init), *EXTRA]:
        value = getattr(item, key, None)
        if isinstance(value, Enum):
            value = value.name
        elif isinstance(value, datetime):
            value = value.isoformat()
        elif isinstance(value, Decimal):
            value = float(value)
        result[key] = value
    return json.dumps(result, allow_nan=False, sort_keys=True)


def decode(payload, table):
    row = json.loads(payload)
    extra = {key: row.pop(key, None) for key in EXTRA}
    for key, enum in ENUMS.items():
        if row.get(key) is not None:
            row[key] = enum[row[key]]
    if row.get("datetime"):
        row["datetime"] = datetime.fromisoformat(row["datetime"])
    item = (OrderData if table == "orders" else TradeData)(**row)
    item.__dict__.update(extra)
    return item


class ExecutionJournal:
    def __init__(self, path, gateway):
        self.path = path
        self.gateway = gateway
        self.lock = RLock()
        self.active = {}
        self.activity_at = {}
        with closing(sqlite3.connect(path, timeout=3)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS execution_latest (
                gateway TEXT, account TEXT, table_name TEXT, trading_day TEXT, native_id TEXT,
                payload TEXT NOT NULL, PRIMARY KEY (gateway, account, table_name, trading_day, native_id)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS execution_order_updates (
                sequence INTEGER PRIMARY KEY, gateway TEXT, account TEXT, trading_day TEXT,
                native_id TEXT, payload TEXT NOT NULL, observed_at TEXT DEFAULT CURRENT_TIMESTAMP
            )""")

    def record(self, table, rows):
        keys = [
            (
                self.gateway,
                row.source_account,
                table,
                getattr(row, "trading_day", None) or "",
                row.orderid if table == "orders" else row.tradeid,
                encode(row),
            )
            for row in rows
        ]
        if not keys:
            return
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            for key in keys:
                previous = db.execute(
                    """SELECT payload FROM execution_latest WHERE
                    gateway=? AND account=? AND table_name=? AND trading_day=? AND native_id=?""",
                    key[:-1],
                ).fetchone()
                if previous and previous[0] == key[-1]:
                    continue
                db.execute("INSERT OR REPLACE INTO execution_latest VALUES (?,?,?,?,?,?)", key)
                if table == "orders":
                    db.execute(
                        """INSERT INTO execution_order_updates
                        (gateway,account,trading_day,native_id,payload) VALUES (?,?,?,?,?)""",
                        (key[0], key[1], key[3], key[4], key[5]),
                    )

    def history(self, table, account):
        with closing(sqlite3.connect(self.path, timeout=3)) as db:
            return [
                decode(payload, table)
                for (payload,) in db.execute(
                    "SELECT payload FROM execution_latest WHERE gateway=? AND table_name=? AND account=?",
                    (self.gateway, table, account),
                )
            ]

    def observe_order(self, order):
        with self.lock:
            self.activity_at[order.orderid] = monotonic()
            if order.is_active():
                self.active[order.orderid] = order
            else:
                self.active.pop(order.orderid, None)

    def replace_active(self, orders, requested_at, *, complete):
        if not complete:
            return
        with self.lock:
            newer = {key for key, stamp in self.activity_at.items() if stamp >= requested_at}
            current = {order.orderid: order for order in orders if order.is_active() and order.orderid not in newer}
            current.update({key: order for key, order in self.active.items() if key in newer})
            self.active = current
            self.activity_at = {key: stamp for key, stamp in self.activity_at.items() if key in newer}

    def current_orders(self, now):
        with self.lock:
            return [
                order
                for order in self.active.values()
                if (not getattr(order, "valid_until", None) or datetime.fromisoformat(order.valid_until) > now)
            ]


def attach_history(gate, path, setting, kind, main):
    """Keep observed history separate from active membership after a restart."""
    import hashlib

    account = getattr(gate, "source_account", None)
    if kind == "binance_spot":
        account = hashlib.sha256(setting["API Key"].encode()).hexdigest()
    elif kind == "mock":
        account = "USD"
    if not account and kind != "ib":
        raise ValueError("ACCOUNT_REQUIRED")
    journal = ExecutionJournal(path, gate.gateway_name)

    def wrap(method, table):
        def record(item):
            row = copy(item)
            row.source_account = gate.account if kind == "ib" else account
            row.source_market = kind
            if kind in ("ctp", "sopt"):
                row.trading_day = getattr(gate, "trading_day", None)
            if row.source_account and (kind != "ib" or table != "orders" or hasattr(row, "source_order")):
                journal.record(table, [row])
            method(item)

        return record

    def view(table):
        if kind == "ib":
            if not gate.account:
                return []
            if table == "active_orders":
                return gate.ib_orders.active_orders()
            return journal.history(table, gate.account)
        if table == "active_orders":
            if kind == "sopt":
                rows = [copy(item) for item in gate.active_orders()]
                for row in rows:
                    row.source_market = kind
                    row.source_account = account
                return rows
            return [item for item in main.get_all_active_orders() if item.gateway_name == gate.gateway_name]
        return journal.history(table, account)

    gate.on_order = wrap(gate.on_order, "orders")
    gate.on_trade = wrap(gate.on_trade, "trades")
    gate.execution_view = view
