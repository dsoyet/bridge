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
STATES = {
    "NEW": "ACCEPTED",
    "PARTIALLY_FILLED": "PARTIALLY_FILLED",
    "FILLED": "FILLED",
    "CANCELED": "CANCELLED",
    "REJECTED": "REJECTED",
    "EXPIRED": "REJECTED",
    "EXPIRED_IN_MATCH": "REJECTED",
    "PENDING": "PENDING",
}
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
        native = kind in ("ctp", "qmt", "mock")
        evidence = dict(vt_orderid=order.get("vt_orderid"), gateway_received=False, checks={"native": True})
        if native:
            evidence.update(server=self.runtime.instance_id, trading_day=getattr(gate, "trading_day", None))
        if action == "cancel":
            oid = order["vt_orderid"]
            if kind == "qmt":
                target = next((o for o in gate.execution_view("active_orders") if o.vt_orderid == oid), None)
            else:
                target = self.runtime.main.get_order(oid)
            if not target or target.gateway_name != name or not target.is_active():
                raise ValueError("ACTIVE_ORDER_NOT_FOUND")
            if kind == "ib" and not gate.ib_orders.cancelable(target):
                raise PermissionError("IB_ORDER_NOT_OWNED_BY_CLIENT")
            if not native:
                evidence["checks"] = {"owned_gateway_account": True, "active_order": True}
            evidence["order_key"] = (
                gate.spot_orders.cancel_key(target) if kind == "binance_spot" else target.orderid
            )
            if kind == "binance_portfolio":
                contract = gate.um_name_contract_map.get(target.orderid.partition(":")[0])
                if not contract or contract.symbol != target.symbol:
                    raise ValueError("PORTFOLIO_MARKET_READ_ONLY")
            return evidence, target

        # Preserve the venue reference derived from the entire request ID.
        digest = sha256(order["client_order_id"].encode()).hexdigest()
        ref = "cq" + digest[:20] if native else "ct" + digest[:28]
        if kind.startswith("binance"):
            # The official APIs append their incremented order counter to order_prefix.
            ref += "1"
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
        if kind == "binance_portfolio":
            self.check_portfolio(order)
            symbol = gate.portfolio.validate(req)
            prepared = req
        elif kind == "binance_spot":
            symbol = gate.spot_orders.validate(req)
            prepared = req
            evidence["checks"] = {"contract_rules": True}
        elif kind == "ib":
            prepared = gate.ib_orders.prepare(req, order["time_in_force"])
            self.check_ib_funds(order, gate, prepared[0])
            evidence["checks"] = {"contract_rules": True, "fresh_account": True}
        else:
            if kind == "qmt":
                gate.prepare_order(req)
                gate.check_execution_funds(req)
            else:
                self.validate_futures(req, name)
                req.price = float(req.price)
                req.volume = int(req.volume)
            prepared = req
        key = symbol + ":" + ref if kind in ("binance_portfolio", "binance_spot") else ref
        evidence["order_key"] = key
        if kind == "binance_portfolio":
            evidence["vt_orderid"] = name + "." + key
        if kind.startswith("binance"):
            for field in ("price", "volume"):
                value = getattr(req, field)
                if Decimal(str(float(value))) != value:
                    raise ValueError("BINANCE_PRECISION_LOSS")
                setattr(req, field, float(value))
        return evidence, prepared

    def check_portfolio(self, order):
        view = self.runtime.snapshots.view(order["gateway"], "accounts")
        if not any(row.get("accountid") == order["account"] and (row.get("available") or 0) > 0
                   for row in view["items"]):
            raise PermissionError("NO_FRESH_AVAILABLE_FUNDS")

    def check_ib_funds(self, order, gate, ib_contract):
        evidence = self.runtime.snapshots.view(order["gateway"], "accounts")
        currency = ib_contract.currency
        account_id = f"{gate.api.account}.{currency}"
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

    def validate_futures(self, req, name):
        from vnpy.trader.constant import Offset, Exchange, Direction

        contract = self.runtime.contract(name, req.vt_symbol)
        if not contract or contract.gateway_name != name:
            raise ValueError("CONTRACT_NOT_AVAILABLE")
        step = Decimal(str(contract.pricetick))
        price = Decimal(str(req.price))
        if step <= 0 or price % step or Decimal(str(float(price))) != price:
            raise ValueError("INVALID_PRICE_TICK")
        if (
            req.volume % 1
            or req.volume < contract.min_volume
            or req.volume > 2147483647
            or (contract.max_volume and req.volume > contract.max_volume)
        ):
            raise ValueError("INVALID_VOLUME")
        if req.offset == Offset.OPEN:
            return
        split = req.exchange in (Exchange.SHFE, Exchange.INE)
        if req.offset not in ((Offset.CLOSETODAY, Offset.CLOSEYESTERDAY) if split else (Offset.CLOSE,)):
            raise ValueError("EXPLICIT_CLOSE_OFFSET_REQUIRED")
        side = Direction.SHORT if req.direction == Direction.LONG else Direction.LONG
        view = self.runtime.snapshots.view(name, "positions")
        if view["state"] != "live":
            raise ValueError("POSITIONS_NOT_LIVE")
        available = 0
        for pos in view["items"]:
            if pos["vt_symbol"] == req.vt_symbol and pos["direction"]["name"] == side.name:
                qty = pos["volume"]
                if split:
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
                self.runtime.main.cancel_order(prepared.create_cancel_request(), name)
        elif kind in ("ctp", "qmt", "mock"):
            oid = self.runtime.main.send_order(prepared, name)
            if kind != "qmt":
                if not oid or not oid.startswith(name + "."):
                    raise RuntimeError("NO_NATIVE_ID")
                evidence.update(vt_orderid=oid, order_key=oid.split(".", 1)[1])
        elif kind.startswith("binance"):
            api = gate.trade_api if kind == "binance_spot" else gate.rest_api
            with gate.order_lock:
                if kind == "binance_portfolio":
                    gate.portfolio.validate(prepared)
                    if gate.portfolio.uncertain:
                        raise RuntimeError("PORTFOLIO_RECOVERY_PENDING")
                ref = key.split(":", 1)[1]
                api.order_prefix, api.order_count = ref[:-1], 0
                oid = gate.send_order(prepared)
                if oid != name + "." + ref:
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

    def result(self, db, row, gate):
        evidence = json.loads(row["evidence"])
        key = evidence.get("order_key")
        status = row["status"]
        kind = self.runtime.entry(row["gateway"])["kind"]
        if status not in FINAL and kind in ("ctp", "mock"):
            if evidence["server"] != self.runtime.instance_id or evidence.get("trading_day") != getattr(
                gate, "trading_day", None
            ):
                status = "UNKNOWN"
            elif evidence["vt_orderid"]:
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
        elif key and status not in FINAL and kind != "binance_portfolio":
            if kind == "binance_spot":
                update = gate.spot_orders.reconcile_intent(key, row["action"], evidence.get("vt_orderid"))
            else:
                adapter = gate.ib_orders if kind == "ib" else gate
                update = adapter.reconcile_intent(key, row["action"])
            if update is not None:
                status, evidence["vt_orderid"] = update
            elif kind == "binance_spot" and time() - datetime.fromisoformat(row["created"]).timestamp() > 20:
                status = "UNKNOWN"
        elif key and status not in FINAL:
            gate = gate.portfolio
            with gate.record_lock:
                exchange = gate.records["orders"].get(key, {}).copy()
            raw_state = exchange.get("status")
            if (
                raw_state
                and raw_state != "PENDING"
                and (
                    row["action"] != "cancel" or raw_state in {"CANCELED", "FILLED", "EXPIRED", "EXPIRED_IN_MATCH"}
                )
            ):
                status = STATES.get(raw_state, "UNKNOWN")
                evidence.update(exchange_status=raw_state, exchange_order_id=exchange.get("orderId"))
            elif (
                status == "UNKNOWN"
                or time() - datetime.fromisoformat(row["created"]).timestamp() > 20
            ):
                status = "UNKNOWN"
                symbol, client = key.split(":", 1)
                # The gateway normally reconciles each pending order on its existing poll.
                if not exchange and gate.rest.active:
                    gate.query_one(symbol, client)
        if status != row["status"] or canonical(evidence) != row["evidence"]:
            db.execute(
                "UPDATE intents SET status=?,evidence=? WHERE id=?", (status, canonical(evidence), row["id"])
            )
            self.audit(db, row["id"], status)
        result = {"request_id": row["id"], "state": status, **evidence}
        if kind not in ("ctp", "mock"):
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
