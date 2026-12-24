"""Durable order requests. Commit UNKNOWN before any broker side effect."""

from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import json
import os
import re
import sqlite3
from time import time, monotonic, sleep

from .trading_accounts import trading_account, trading_ready

FINAL = {"REJECTED", "CANCELLED", "FILLED"}
ORDER_FIELDS = {
    "gateway",
    "account",
    "vt_symbol",
    "direction",
    "offset",
    "order_type",
    "price",
    "volume",
    "time_in_force",
    "post_only",
    "reduce_only",
    "client_order_id",
}
CANCEL_FIELDS = {"gateway", "account", "vt_orderid", "client_order_id"}


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def decimal(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,16}(?:\.[0-9]{1,12})?", value):
        raise ValueError("INVALID_DECIMAL")
    number = Decimal(value)
    if number <= 0:
        raise ValueError("INVALID_DECIMAL")
    return number


def capabilities(runtime, name):
    kind = runtime.entry(name)["kind"]
    portfolio = kind == "binance_portfolio"
    return dict(
        execution_enabled=runtime.policy.allow_trading,
        order_types=["LIMIT", "MARKET", "FAK", "FOK"] if portfolio else ["LIMIT"],
        time_in_force={
            "binance_spot": ["GTC"],
            "ib": ["DAY", "GTC"],
            "binance_portfolio": ["GTC", "IOC", "FOK"],
        }.get(kind, ["DAY"]),
        post_only=False,
        reduce_only=False,
        **({"markets": {"um": "one_way", "cm": "read_only", "margin": "read_only"}} if portfolio else {}),
    )


class Orders:
    def __init__(self, runtime):
        self.runtime = runtime
        self.path = Path(runtime.root) / "order-intents.sqlite3"
        os.close(os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600))
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS intents (
                id TEXT PRIMARY KEY, action TEXT NOT NULL, actor TEXT NOT NULL,
                gateway TEXT NOT NULL, account TEXT NOT NULL, client_id TEXT NOT NULL,
                raw TEXT NOT NULL, normalized TEXT NOT NULL, created TEXT NOT NULL,
                status TEXT NOT NULL, evidence TEXT NOT NULL,
                UNIQUE (action,gateway,account,client_id)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS audit (
                at TEXT NOT NULL, actor TEXT NOT NULL, request_id TEXT,
                action TEXT NOT NULL, gateway TEXT, account TEXT, code TEXT NOT NULL
            )""")
        self.path.chmod(0o600)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=3)
        db.row_factory = sqlite3.Row
        return db

    def route(self, method, request_id, gateway, payload):
        if not isinstance(payload, dict) or payload.keys() & {"gateway", "client_order_id"}:
            raise ValueError("INVALID_ORDER_FIELDS")
        if method == "get_trading_operation":
            result = self.operation(request_id, gateway, payload["account"])
            if result.get("vt_orderid"):
                result["execution"] = self.execution_evidence(gateway, result)
            return result
        action = {"send_order": "submit", "cancel_order": "cancel"}[method]
        if not re.fullmatch("[a-f0-9]{32}", request_id):
            raise ValueError("INVALID_REQUEST_ID")
        account = payload["account"]
        if not isinstance(account, str) or not account:
            raise PermissionError("ACCOUNT_MISMATCH")
        kind = self.runtime.entry(gateway)["kind"]
        order = dict(payload, gateway=gateway, account=account, client_order_id=request_id)
        if action == "cancel":
            if (
                order.keys() != CANCEL_FIELDS
                or not isinstance(order["vt_orderid"], str)
                or not order["vt_orderid"].startswith(gateway + ".")
            ):
                raise ValueError("WRONG_GATEWAY")
        else:
            if order.keys() != ORDER_FIELDS:
                raise ValueError("INVALID_ORDER_FIELDS")

        gate = self.runtime.main.gateways[gateway]
        generation = self.runtime.status.snapshot_evidence(gateway)[0]

        def check():
            epoch, row = self.runtime.status.snapshot_evidence(gateway)
            bound = trading_account(gate, kind)
            if epoch != generation or bound != account:
                raise PermissionError("ACCOUNT_MISMATCH")
            if kind == "binance_portfolio" and gate.portfolio.hedged is True:
                raise ValueError("HEDGE_MODE_TRADING_UNSUPPORTED")
            if not trading_ready(self.runtime, gateway, row, bound):
                raise ValueError("GATEWAY_NOT_READY")

        result = self.execute_once(action, payload, order, gate, kind, check)
        # IB and QMT report the true broker ID asynchronously. Read only, never resend.
        if action == "submit" and not result.get("vt_orderid") and result["state"] == "PENDING":
            deadline = monotonic() + 3
            while monotonic() < deadline and result["state"] == "PENDING" and not result.get("vt_orderid"):
                sleep(0.1)
                result = self.operation(request_id, gateway, account)
        return result

    def validate_order(self, kind, order):
        if type(order["post_only"]) is not bool or type(order["reduce_only"]) is not bool:
            raise ValueError("BOOLEAN_REQUIRED")
        if kind != "binance_portfolio":
            if kind in ("ib", "binance_spot") and order["offset"] != "NONE":
                raise ValueError("UNSUPPORTED_OFFSET")
            tif = {"ib": {"GTC", "DAY"}, "binance_spot": {"GTC"}}.get(kind, {"DAY"})
            if (
                order["direction"] not in {"LONG", "SHORT"}
                or order["order_type"] != "LIMIT"
                or order["time_in_force"] not in tif
                or order["post_only"]
                or order["reduce_only"]
            ):
                raise ValueError("INVALID_ORDER_OPTIONS")
        else:
            if order["post_only"] or order["time_in_force"] == "GTX":
                raise ValueError("POST_ONLY_UNSUPPORTED")
            if order["reduce_only"] or order["offset"] == "CLOSE":
                raise ValueError("REDUCE_ONLY_UNSUPPORTED")
            tif = {
                "LIMIT": "GTC",
                "MARKET": None,
                "FAK": "IOC",
                "FOK": "FOK",
            }
            if (
                order["direction"] not in ("LONG", "SHORT")
                or order["offset"] not in ("OPEN", "CLOSE", "NONE")
                or order["order_type"] not in tif
                or order["time_in_force"] != tif[order["order_type"]]
                or order["order_type"] == "MARKET"
                and order["price"] is not None
            ):
                raise ValueError("INVALID_PORTFOLIO_PARAMETERS")

    def plan(self, action, order, gate, kind):
        """Prepare once. No submission or cancellation before the durable intent."""
        from vnpy.trader.constant import Direction, Exchange, Offset, OrderType
        from vnpy.trader.object import OrderRequest

        name = order["gateway"]
        native = kind in ("ctp", "sopt", "qmt", "mock")
        evidence = dict(vt_orderid=order.get("vt_orderid"), gateway_received=False, checks={"native": True})
        if native:
            evidence.update(server=self.runtime.instance_id, trading_day=getattr(gate, "trading_day", None))
        if action == "cancel":
            oid = order["vt_orderid"]
            if kind in ("qmt", "sopt"):
                target = next((o for o in gate.execution_view("active_orders") if o.vt_orderid == oid), None)
            else:
                target = self.runtime.main.get_order(oid)
            if not target or target.gateway_name != name or not target.is_active():
                raise ValueError("ACTIVE_ORDER_NOT_FOUND")
            if kind == "ib" and not gate.ib_orders.cancelable(target):
                raise PermissionError("IB_ORDER_NOT_OWNED_BY_CLIENT")
            if not native:
                evidence["checks"] = {"owned_gateway_account": True, "active_order": True}
            if kind.startswith("binance"):
                market = gate.spot_orders if kind == "binance_spot" else gate.portfolio
                evidence["order_key"] = market.cancel_key(target)
            else:
                evidence["order_key"] = target.orderid
            if kind == "sopt":
                evidence["cancel_reference"] = order["client_order_id"]
            return evidence, target

        # Preserve the venue reference derived from the entire request ID.
        digest = sha256(order["client_order_id"].encode()).hexdigest()
        ref = "cq" + digest[:20] if native else "ct" + digest[:28]
        symbol, exchange = order["vt_symbol"].rsplit(".", 1)
        req = OrderRequest(
            symbol,
            Exchange(exchange),
            Direction[order["direction"]],
            OrderType[order["order_type"]],
            decimal(order["volume"]),
            0 if order["order_type"] == "MARKET" else decimal(order["price"]),
            Offset[order["offset"]],
            ref if native else "",
        )
        if kind.startswith("binance"):
            if kind == "binance_portfolio":
                self.check_portfolio(order)
            else:
                evidence["checks"] = {"contract_rules": True}
            key = gate.prepare_order(req, ref)
            prepared = req
        elif kind == "ib":
            prepared = gate.ib_orders.prepare(req, order["time_in_force"])
            self.check_ib_funds(order, gate, prepared[0])
            evidence["checks"] = {"contract_rules": True, "fresh_account": True}
        else:
            if kind == "qmt":
                gate.prepare_order(req)
                gate.check_execution_funds(req)
            else:
                self.validate_native(req, name, gate, kind)
                req.price = float(req.price)
                req.volume = int(req.volume)
            prepared = req
        evidence["order_key"] = key if kind.startswith("binance") else ref
        if kind == "binance_portfolio":
            evidence["vt_orderid"] = name + "." + key
        return evidence, prepared

    def check_portfolio(self, order):
        view = self.runtime.snapshots.view(order["gateway"], "accounts")
        if not any(row.get("accountid") == order["account"] and (row.get("available") or 0) > 0
                   for row in view["items"]):
            raise PermissionError("NO_FRESH_AVAILABLE_FUNDS")

    def check_ib_funds(self, order, gate, ib_contract):
        evidence = self.runtime.snapshots.view(order["gateway"], "accounts")
        currency = ib_contract.currency
        account_id = f"{gate.account}.{currency}"
        account = next((item for item in evidence["items"] if item.get("accountid") == account_id), None)
        received = evidence.get("confirmed_at") or evidence.get("data_at")
        fresh_seconds = 240
        if (
            account is None
            or evidence["state"] != "live"
            or not received
            or not 0 <= time() - datetime.fromisoformat(received).timestamp() <= fresh_seconds
        ):
            raise PermissionError("ACCOUNT_DATA_NOT_FRESH")
        needs_funds = order["direction"] == "LONG"
        if needs_funds and (account.get("available") is None or account["available"] <= 0):
            raise PermissionError("NO_FRESH_AVAILABLE_FUNDS")

    def validate_native(self, req, name, gate, kind):
        from vnpy.trader.constant import Offset, Direction

        contract = self.runtime.contract(name, req.vt_symbol)
        if not contract or contract.gateway_name != name:
            raise ValueError("CONTRACT_NOT_AVAILABLE")
        gate.validate_order(req, contract)
        if kind == "sopt":
            funds = self.runtime.snapshots.view(name, "accounts")
            if funds["state"] != "live" or len(funds["items"]) != 1:
                raise PermissionError("NO_FRESH_AVAILABLE_FUNDS")
            gate.check_funds(req, contract, funds["items"][0]["available"])
        if req.offset == Offset.OPEN:
            return
        side = Direction.SHORT if req.direction == Direction.LONG else Direction.LONG
        view = self.runtime.snapshots.view(name, "positions")
        if view["state"] != "live":
            raise ValueError("POSITIONS_NOT_LIVE")
        available = 0
        for pos in view["items"]:
            if pos["vt_symbol"] == req.vt_symbol and pos["direction"]["name"] == side.name:
                qty = pos["volume"]
                if req.offset in (Offset.CLOSETODAY, Offset.CLOSEYESTERDAY):
                    qty = pos["yd_volume"] if req.offset == Offset.CLOSEYESTERDAY else qty - pos["yd_volume"]
                available += max(0, qty - pos["frozen"])
        if req.volume > available:
            raise ValueError("INSUFFICIENT_POSITION")

    def dispatch(self, action, gate, kind, prepared, evidence):
        name = gate.gateway_name
        key = evidence["order_key"]
        if action == "cancel":
            if kind == "ib":
                gate.ib_orders.cancel(prepared)
            elif kind.startswith("binance"):
                with gate.order_lock:
                    gate.cancel_order(prepared.create_cancel_request())
            else:
                cancel = prepared.create_cancel_request()
                if kind == "sopt":
                    cancel.reference = evidence["cancel_reference"]
                self.runtime.main.cancel_order(cancel, name)
        elif kind in ("ctp", "sopt", "qmt", "mock"):
            oid = self.runtime.main.send_order(prepared, name)
            if kind != "qmt":
                if not oid or not oid.startswith(name + "."):
                    raise RuntimeError("NO_NATIVE_ID")
                evidence.update(vt_orderid=oid, order_key=oid.split(".", 1)[1])
        elif kind.startswith("binance"):
            with gate.order_lock:
                oid = gate.send_order(prepared)
                if oid != name + "." + prepared.reference:
                    raise RuntimeError("BINANCE_ORDER_ID_MISMATCH")
                if kind == "binance_spot":
                    evidence["vt_orderid"] = oid
        else:
            gate.ib_orders.place_prepared_order(prepared, key)

    @staticmethod
    def audit(db, request_id, code):
        # The existing schema also stores the original actor for pre-Bridge requests.
        db.execute(
            """INSERT INTO audit SELECT ?,actor,id,action,gateway,account,?
                      FROM intents WHERE id=?""",
            (utc_now(), code, request_id),
        )

    @staticmethod
    def reconcile_ib(gate, key, action):
        from vnpy.trader.constant import Status
        order = gate.ib_orders.find_order(key, action)
        if order is None and gate.account:
            order = next((row for row in gate.execution_view("orders")
                          if (getattr(row, "order_ref", None) if action == "submit" else row.orderid) == key), None)
        if order is None:
            return None
        outcome = {
            Status.NOTTRADED: "ACCEPTED", Status.PARTTRADED: "PARTIALLY_FILLED", Status.ALLTRADED: "FILLED",
            Status.CANCELLED: "CANCELLED", Status.REJECTED: "REJECTED",
        }.get(order.status)
        if outcome is not None and (action != "cancel" or outcome in {"CANCELLED", "FILLED", "REJECTED"}):
            return outcome, order.vt_orderid

        return None

    def result(self, db, row, gate):
        evidence = json.loads(row["evidence"])
        key = evidence.get("order_key")
        status = row["status"]
        kind = self.runtime.entry(row["gateway"])["kind"]
        if status not in FINAL and kind in ("ctp", "sopt", "mock"):
            if evidence["server"] != self.runtime.instance_id or evidence.get("trading_day") != getattr(
                gate, "trading_day", None
            ):
                status = "UNKNOWN"
            elif kind == "sopt" and row["action"] == "cancel" and gate.cancel_rejected(row["id"]):
                status = "REJECTED"
            elif evidence["vt_orderid"] or kind == "sopt":
                if kind == "sopt":
                    native = gate.reported_order(key)
                    if native is None:
                        status = "UNKNOWN"
                    else:
                        evidence["vt_orderid"] = native.vt_orderid
                else:
                    native = self.runtime.main.get_order(evidence["vt_orderid"])
                if native and native.gateway_name == row["gateway"]:
                    current = {
                        "NOTTRADED": "ACCEPTED",
                        "PARTTRADED": "PARTIALLY_FILLED",
                        "ALLTRADED": "FILLED",
                        "CANCELLED": "CANCELLED",
                        "REJECTED": "REJECTED",
                    }.get(native.status.name)
                    if current and (row["action"] == "submit" or current in FINAL):
                        status = current
                if (kind == "sopt" and status == "PENDING"
                        and time() - datetime.fromisoformat(row["created"]).timestamp() > 20):
                    status = "UNKNOWN"
        elif key and status not in FINAL and kind != "binance_portfolio":
            if kind == "binance_spot":
                update = gate.spot_orders.reconcile_intent(key, row["action"], evidence.get("vt_orderid"))
            elif kind == "ib":
                update = self.reconcile_ib(gate, key, row["action"])
            else:
                update = gate.reconcile_intent(key, row["action"])
            if update is not None:
                status, evidence["vt_orderid"] = update
            elif kind == "binance_spot" and time() - datetime.fromisoformat(row["created"]).timestamp() > 20:
                status = "UNKNOWN"
        elif key and status not in FINAL:
            gate = gate.portfolio
            outcome = gate.order_result(key, row["action"])
            if outcome:
                status, details = outcome
                evidence.update(details)
            elif status == "UNKNOWN" or time() - datetime.fromisoformat(row["created"]).timestamp() > 20:
                status = "UNKNOWN"
                gate.recover_missing(key)
        if status != row["status"] or canonical(evidence) != row["evidence"]:
            db.execute(
                "UPDATE intents SET status=?,evidence=? WHERE id=?", (status, canonical(evidence), row["id"])
            )
            self.audit(db, row["id"], status)
        result = {"request_id": row["id"], "state": status, **evidence}
        if kind not in ("ctp", "sopt", "mock"):
            result["ok"] = status != "REJECTED"
        return result

    @staticmethod
    def error_code(exc):
        code = str(exc)
        return code if re.fullmatch(r"[A-Z0-9_]{3,90}", code) else "TRADING_VALIDATION_FAILED"

    def execution_evidence(self, gateway, result):
        """Compare broker cumulative quantity with actual matching fills at an OMS barrier."""

        def capture():
            oid = result["vt_orderid"]
            order = self.runtime.main.get_order(oid)
            if (
                not order
                or order.gateway_name != gateway
                or self.runtime.status.snapshot()[gateway]["state"] != "READY"
            ):
                return None
            if result.get("server", self.runtime.instance_id) != self.runtime.instance_id:
                return None
            day = getattr(order, "trading_day", None)
            fills = [
                t
                for t in self.runtime.main.get_all_trades()
                if t.gateway_name == gateway
                and t.vt_orderid == oid
                and t.vt_symbol == order.vt_symbol
                and getattr(t, "trading_day", None) == day
            ]
            volume = sum((Decimal(str(t.volume)) for t in fills), Decimal(0))
            return dict(
                order_status=order.status.name,
                reported_traded=str(order.traded),
                observed_volume=str(volume) if fills else None,
                fills_confirmed=bool(fills) and volume == Decimal(str(order.traded)),
            )

        try:
            return self.runtime.rpc.read_on_event_thread(capture)
        except (TimeoutError, RuntimeError):
            return None

    def operation(self, request_id, gateway, account):
        with closing(self.connect()) as db, db:
            row = db.execute(
                "SELECT * FROM intents WHERE id=? AND gateway=? AND account=?", (request_id, gateway, account)
            ).fetchone()
            gate = self.runtime.main.gateways.get(gateway)
            if not row or not gate:
                return {"request_id": request_id, "state": "UNKNOWN"}
            if trading_account(gate, self.runtime.entry(gateway)["kind"]) != account:
                return {"request_id": request_id, "state": "UNKNOWN"}
            try:
                return self.result(db, row, gate)
            except Exception:
                return {"request_id": request_id, "state": "UNKNOWN"}

    def execute_once(self, action, payload, order, gate, kind, check):
        request_id = order["client_order_id"]
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM intents WHERE id=?", (request_id,)).fetchone()
            if existing:
                if existing["action"] != action or existing["normalized"] != canonical(order):
                    raise PermissionError("CONFLICTING_CLIENT_ORDER_ID")
                if trading_account(gate, kind) != order["account"]:
                    raise PermissionError("ACCOUNT_MISMATCH")
                try:
                    return self.result(db, existing, gate)
                except Exception:
                    return {"request_id": request_id, "state": "UNKNOWN"}
            if action == "submit":
                self.validate_order(kind, order)
            check()
            evidence, plan = self.plan(action, order, gate, kind)
            db.execute(
                "INSERT INTO intents VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (
                    request_id,
                    action,
                    "bridge",
                    order["gateway"],
                    order["account"],
                    order["client_order_id"],
                    canonical(payload),
                    canonical(order),
                    utc_now(),
                    "UNKNOWN",
                    canonical(evidence),
                ),
            )
            self.audit(db, request_id, "INTENT_RECORDED")

        try:
            check()
            self.dispatch(action, gate, kind, plan, evidence)
            evidence["gateway_received"] = True
            state = "PENDING"
        except Exception:
            state = "UNKNOWN"
        with closing(self.connect()) as db, db:
            db.execute(
                "UPDATE intents SET status=?,evidence=? WHERE id=?", (state, canonical(evidence), request_id)
            )
            self.audit(db, request_id, state)
            try:
                return self.result(
                    db, db.execute("SELECT * FROM intents WHERE id=?", (request_id,)).fetchone(), gate
                )
            except Exception:
                return dict(request_id=request_id, state="UNKNOWN", **evidence)
