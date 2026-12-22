"""Portfolio equity, durable UM evidence and read-only recovery for vnpy_binance."""

import hashlib
import json
import math
import time
from collections import Counter
from copy import copy
from datetime import datetime, timezone
from decimal import Decimal
from threading import RLock, local

import httpx
from vnpy.trader.constant import Direction, Exchange, Offset, OrderType
from vnpy.trader.object import AccountData, TradeData
from vnpy_binance.portfolio_gateway import (
    ORDERTYPE_BINANCE2VT,
    ORDERTYPE_VT2BINANCE,
    MarketType,
    generate_datetime,
    get_market_type,
)

from .binance_history import query_klines
from .binance_income import signed_get
from .income import PATH as INCOME_PATH

TERMINAL = {"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"}
TRADE_PAGE_SIZE = 1000
TRADE_INITIAL_WINDOW_MS = 24 * 60 * 60 * 1000


def offset_for(side, position_side, reduce=False):
    if position_side == "LONG":
        return Offset.OPEN if side == "BUY" else Offset.CLOSE
    if position_side == "SHORT":
        return Offset.OPEN if side == "SELL" else Offset.CLOSE
    return Offset.CLOSE if reduce else Offset.NONE


class Portfolio:
    def __init__(self, gateway):
        self.gateway = gateway
        self.gateway_name = gateway.gateway_name
        self.rest = gateway.rest_api
        self.last_poll = 0
        self.mode_at = 0
        self.account_normal = False
        self.last_explicit_trade_track = float("-inf")
        self.hedged = None
        self.rules = {}
        self.context = local()
        self.native_trade = gateway.on_trade
        self.native_order = gateway.on_order
        gateway.on_order = self.order
        gateway.on_trade = self.trade
        self.records = {"orders": {}, "trades": {}, "cursors": {}}
        self.record_lock = RLock()
        self.journal = None
        self.trade_sync = set()
        self.trade_history_inflight = set()
        self.trade_history_errors = {}
        self.trade_history_last_sync = {}
        self.emitted_trades = set()
        self.emitted_trade_counts = Counter()
        self.uncertain = set()

    def order(self, order):
        contract = self.gateway.get_contract_by_symbol(order.symbol)
        market = get_market_type(order.symbol)
        client = order.orderid
        order = copy(order)
        prefix = contract.name if market == MarketType.UM else market.value + ":" + contract.name
        order.orderid = prefix + ":" + client
        order.vt_orderid = self.gateway_name + "." + order.orderid
        if market == MarketType.UM:
            row = getattr(self.context, "row", None)
            if row is None:
                # Native submitting events and stream reports lack durable exchange metadata.
                raw = getattr(self.context, "execution", {})
                kind, tif = ORDERTYPE_VT2BINANCE[order.type]
                row = dict(
                    symbol=contract.name,
                    clientOrderId=client,
                    orderId=raw.get("i"),
                    type=kind,
                    timeInForce=tif,
                    side="BUY" if order.direction == Direction.LONG else "SELL",
                    price=str(order.price),
                    origQty=str(order.volume),
                    executedQty=str(order.traded),
                    time=raw.get("T", int(time.time() * 1000)),
                    positionSide=raw.get("ps", "BOTH"),
                    reduceOnly=raw.get("R", False),
                    status=raw.get("X", "PENDING"),
                )
                if not self.record_order(row):
                    return
            order.extra = dict(
                source=getattr(self.context, "source", "native"),
                exchange_order_id=str(row.get("orderId") or ""),
                client_order_id=client,
                position_side=row.get("positionSide", "BOTH"),
                uncertain=row["status"] == "PENDING",
            )
            order.offset = offset_for(row["side"], row.get("positionSide"), row.get("reduceOnly"))
        self.native_order(order)

    def trade(self, trade):
        market = get_market_type(trade.symbol)
        symbol = self.gateway.get_contract_by_symbol(trade.symbol).name
        if market == MarketType.UM:
            raw = self.context.execution
            self.accept_trade(
                dict(
                    symbol=symbol,
                    clientOrderId=trade.orderid,
                    orderId=raw["i"],
                    id=trade.tradeid,
                    side=raw["S"],
                    positionSide=raw.get("ps", "BOTH"),
                    price=raw["L"],
                    qty=raw["l"],
                    time=raw["T"],
                    commission=raw.get("n"),
                    commissionAsset=raw.get("N"),
                    realizedPnl=raw.get("rp"),
                ),
                "private_ws",
            )
            return
        prefix = market.value + ":" + symbol + ":"
        trade.orderid = prefix + trade.orderid
        trade.tradeid = prefix + str(trade.tradeid)
        trade.__post_init__()
        self.native_trade(trade)

    def persist_records(self):
        if self.journal:
            temporary = self.journal.with_suffix(".tmp")
            temporary.write_text(json.dumps(self.records, ensure_ascii=False), encoding="utf-8")
            temporary.replace(self.journal)

    def connect(self, setting):
        from vnpy.trader import utility

        if setting["Server"] != "REAL":
            raise ValueError("PORTFOLIO_REAL_ENDPOINT_ONLY")

        self.journal = utility.TEMP_DIR / ("portfolio-" + self.gateway_name + ".json")
        identity = hashlib.sha256(setting["API Key"].encode()).hexdigest()
        if self.journal.exists():
            restored = json.loads(self.journal.read_text(encoding="utf-8"))
            if restored.get("identity") != identity:
                raise ValueError("PORTFOLIO_JOURNAL_ACCOUNT_MISMATCH")
            self.records = restored
            self.uncertain.update(
                self.order_key(row)
                for row in self.records["orders"].values()
                if row.get("status") == "PENDING"
            )
        else:
            self.records["identity"] = identity

    def income_page(self, start, end, limit, *, symbol=None, income_type=None):
        params = dict(startTime=start, endTime=end, limit=limit)
        if symbol is not None:
            params["symbol"] = symbol
        if income_type is not None:
            params["incomeType"] = income_type
        return signed_get(self.rest, INCOME_PATH, params)

    def mark_uncertain(self, key):
        with self.record_lock:
            if self.records["orders"].get(key, {}).get("status") not in TERMINAL:
                self.uncertain.add(key)

    def query_one(self, symbol, client_id):
        key = symbol + ":" + client_id
        self.rest.add_request(
            "GET",
            "/papi/v1/um/order",
            params={"symbol": symbol, "origClientOrderId": client_id},
            callback=lambda data, _: self.accept_order(data, "rest_query"),
            on_failed=lambda *_: self.mark_uncertain(key),
            on_error=lambda *_: self.mark_uncertain(key),
        )

    def recover(self):
        with self.record_lock:
            orders = list(self.records["orders"].values())
            tracked = {symbol: self.records["cursors"].get(symbol) for symbol in self.tracked_trade_symbols()}
        for row in orders:
            if row["status"] not in TERMINAL:
                self.query_one(row["symbol"], row["clientOrderId"])
        for symbol, cursor in sorted(tracked.items()):
            if symbol in self.gateway.um_name_contract_map:
                self.query_trades(symbol, cursor + 1 if cursor is not None else None)

    def restore(self, data):
        self.rules = {row["symbol"]: row for row in data["symbols"]}
        with self.record_lock:
            for row in self.records["orders"].values():
                self.emit_order(row, "local_recovery")
            for row in list(self.records["trades"].values()):
                if row["symbol"] in self.gateway.um_name_contract_map:
                    self.accept_trade(row, "local_recovery")
        self.recover()

    def tracked_trade_symbols(self):
        return (
            set(self.records.get("tracked_trade_symbols", ()))
            | set(self.records["cursors"])
            | {r["symbol"] for r in self.records["orders"].values()}
            | {r["symbol"] for r in self.records["trades"].values()}
        )

    def track_trade_history(self, contract):
        if get_market_type(contract.symbol) != MarketType.UM:
            raise ValueError("UM_TRADE_HISTORY_ONLY")
        with self.record_lock:
            tracked = self.records.setdefault("tracked_trade_symbols", [])
            if contract.name in self.tracked_trade_symbols():
                return
            if len(tracked) >= 16:
                raise RuntimeError("TRADE_HISTORY_TRACK_LIMIT")
            now = time.monotonic()
            if now - self.last_explicit_trade_track < 5:
                raise RuntimeError("TRADE_HISTORY_TRACK_RATE_LIMIT")
            tracked.append(contract.name)
            self.persist_records()
            self.last_explicit_trade_track = now
            cursor = self.records["cursors"].get(contract.name)
        self.query_trades(contract.name, cursor + 1 if cursor is not None else None)

    def trade_history_failed(self, symbol, error):
        with self.record_lock:
            self.trade_history_inflight.discard(symbol)
            self.trade_history_errors[symbol] = error

    def trade_history_status(self):
        with self.record_lock:
            by_symbol = {}
            for symbol in sorted(self.tracked_trade_symbols()):
                contract = self.gateway.um_name_contract_map.get(symbol)
                if contract is None:
                    continue
                count = self.emitted_trade_counts[symbol]
                error = self.trade_history_errors.get(symbol)
                synchronized = symbol in self.trade_sync and not error
                state = (
                    "failed"
                    if error
                    else ("synchronized" if count else "synchronized_empty")
                    if synchronized
                    else "partial"
                    if count
                    else "not_synchronized"
                )
                by_symbol[contract.vt_symbol] = {
                    "state": state,
                    "synchronized": synchronized,
                    "available_count": count,
                    "sync_in_progress": symbol in self.trade_history_inflight,
                    "coverage_start_ms": self.records.get("trade_history_start_ms", {}).get(symbol),
                    "last_success_at": self.trade_history_last_sync.get(symbol),
                    "error": error,
                }
            return by_symbol, sorted(self.trade_sync - self.trade_history_errors.keys())

    @staticmethod
    def order_key(row):
        return row["symbol"] + ":" + row["clientOrderId"]

    def record_order(self, row):
        key = self.order_key(row)
        with self.record_lock:
            previous = self.records["orders"].get(key)
            if previous:
                if float(row.get("executedQty", 0)) < float(previous.get("executedQty", 0)):
                    return
                if previous.get("status") in TERMINAL and row["status"] not in TERMINAL:
                    return
                if (
                    int(row.get("updateTime", row.get("time", 0)))
                    < int(previous.get("updateTime", previous.get("time", 0)))
                    and previous.get("status") != "PENDING"
                ):
                    return
            if previous == row and key not in self.uncertain:
                return False
            self.records["orders"][key] = row
            if row["status"] == "PENDING":
                self.uncertain.add(key)
            else:
                self.uncertain.discard(key)
            self.persist_records()
            return True

    def accept_order(self, row, source):
        with self.record_lock:
            if self.record_order(row):
                self.emit_order(row, source)

    def emit_order(self, row, source):
        if row["symbol"] not in self.gateway.um_name_contract_map:
            return
        data = dict(
            row,
            time=row.get("updateTime", row.get("time", 0)),
            timeInForce=row.get("timeInForce", "GTC"),
            price=row.get("price", 0),
        )
        if data["timeInForce"] == "GTX" or data["type"] == "MARKET":
            data["timeInForce"] = "GTC"
        if data["status"] == "EXPIRED_IN_MATCH":
            data["status"] = "EXPIRED"
        self.context.source = source
        self.context.row = row
        try:
            self.rest.on_query_um_order([data], None)
        finally:
            self.context.row = None
            self.context.source = "native"

    def accept_trade(self, row, source):
        row = dict(row)
        key = row["symbol"] + ":" + str(row["id"])
        with self.record_lock:
            if key in self.emitted_trades:
                return
            client = row.get("clientOrderId")
            if not client:
                match = next(
                    (
                        r
                        for r in self.records["orders"].values()
                        if r["symbol"] == row["symbol"] and str(r.get("orderId")) == str(row["orderId"])
                    ),
                    None,
                )
                if match:
                    client = match["clientOrderId"]
            contract = self.gateway.um_name_contract_map.get(row["symbol"])
            if not contract:
                raise ValueError("PORTFOLIO_UNKNOWN_TRADE_CONTRACT")
            direction = Direction.LONG if row["side"] == "BUY" else Direction.SHORT
            trade = TradeData(
                symbol=contract.symbol,
                exchange=Exchange.GLOBAL,
                orderid=f"{row['symbol']}:{client}"
                if client
                else f"{row['symbol']}:exchange:{row['orderId']}",
                tradeid=key,
                direction=direction,
                offset=offset_for(row["side"], row.get("positionSide", "BOTH")),
                price=float(row["price"]),
                volume=float(row["qty"]),
                datetime=generate_datetime(row["time"]),
                gateway_name=self.gateway_name,
            )
            trade.extra = {
                "exchange_trade_id": str(row["id"]),
                "exchange_order_id": str(row["orderId"]),
                "order_reference": "client_order_id" if client else "exchange_order_id",
                "position_side": row.get("positionSide", "BOTH"),
                "commission": row.get("commission"),
                "commission_asset": row.get("commissionAsset"),
                "realized_pnl": row.get("realizedPnl"),
                "source": source,
            }
            self.records["trades"][key] = dict(row, clientOrderId=client) if client else row
            self.persist_records()
            self.emitted_trades.add(key)
            self.emitted_trade_counts[row["symbol"]] += 1
            self.native_trade(trade)

    def query_trades(self, symbol, from_id=None, *, continuation=False):
        with self.record_lock:
            if symbol in self.trade_history_inflight and not continuation:
                return
            self.trade_history_inflight.add(symbol)
        params = {"symbol": symbol, "limit": TRADE_PAGE_SIZE}
        if from_id is not None:
            params["fromId"] = from_id
        else:
            params["endTime"] = int(time.time() * 1000)
            params["startTime"] = params["endTime"] - TRADE_INITIAL_WINDOW_MS
        try:
            self.rest.add_request(
                "GET",
                "/papi/v1/um/userTrades",
                params=params,
                callback=self.on_trades,
                on_failed=lambda status, req: self.trade_history_failed(
                    req.extra["symbol"], f"TRADE_HISTORY_HTTP_{status}"
                ),
                on_error=lambda _, exc, __, req: self.trade_history_failed(
                    req.extra["symbol"], type(exc).__name__
                ),
                extra={"symbol": symbol, "from_id": from_id, "start_ms": params.get("startTime")},
            )
        except Exception:
            self.trade_history_failed(symbol, "TRADE_HISTORY_QUEUE_FAILED")
            raise

    def on_trades(self, data, request):
        symbol = request.extra["symbol"]
        if not isinstance(data, list) or len(data) > TRADE_PAGE_SIZE:
            raise ValueError("TRADE_HISTORY_INVALID_PAGE")
        if any(row.get("symbol", symbol) != symbol for row in data):
            raise ValueError("TRADE_HISTORY_SYMBOL_MISMATCH")
        ids = [int(row["id"]) for row in data]
        next_id = max(ids) + 1 if ids else None
        previous_start = request.extra.get("from_id")
        if next_id is not None and previous_start is not None and min(ids) < previous_start:
            raise ValueError("TRADE_HISTORY_CURSOR_DID_NOT_ADVANCE")
        for row in sorted(data, key=lambda row: int(row["id"])):
            self.accept_trade(dict(row, symbol=symbol), "rest_recovery")
        with self.record_lock:
            if (start := request.extra.get("start_ms")) is not None:
                # No trades means there is no cursor. A later poll will use a new
                # rolling window, so its lower bound must also move forward.
                bounds = self.records.setdefault("trade_history_start_ms", {})
                if symbol not in self.records["cursors"]:
                    bounds[symbol] = start
            if ids:
                cursors = self.records["cursors"]
                cursors[symbol] = max(cursors.get(symbol, -1), next_id - 1)
            self.persist_records()
            if len(data) < TRADE_PAGE_SIZE:
                self.trade_sync.add(symbol)
                self.trade_history_inflight.discard(symbol)
                self.trade_history_errors.pop(symbol, None)
                self.trade_history_last_sync[symbol] = datetime.now(timezone.utc).isoformat()
                return
        self.query_trades(symbol, next_id, continuation=True)

    def on_query_account(self, data, request):
        equity = float(data["accountEquity"])
        available_raw = data.get("totalAvailableBalance")
        available = float(available_raw) if available_raw not in (None, "") else math.nan
        account = AccountData(
            accountid="PORTFOLIO_USD",
            balance=equity,
            frozen=max(equity - available, 0) if math.isfinite(available) else math.nan,
            gateway_name=self.gateway_name,
        )
        account.available = available
        account.quote_currency = "USD"
        account.extra = {
            "scope": "whole_portfolio_not_um_only",
            "balance_basis": "accountEquity_collateral_adjusted_USD",
            "available_status": "provided" if math.isfinite(available) else "unavailable",
            "frozen_basis": "equity_minus_available_not_exchange_frozen",
            "actual_equity_usd": float(data["actualEquity"]),
            "initial_margin_usd": float(data["accountInitialMargin"]),
            "maintenance_margin_usd": float(data["accountMaintMargin"]),
            "account_status": data["accountStatus"],
            "source_update_time": data.get("updateTime"),
            "received_at": datetime.now(timezone.utc).isoformat(),
            "delivery": "polling_15_seconds",
        }
        self.gateway.on_account(account)

    def one_way(self):
        return self.hedged is False and 0 <= time.monotonic() - self.mode_at <= 45

    def validate(self, req):
        if get_market_type(req.symbol) != MarketType.UM:
            raise ValueError("PORTFOLIO_MARKET_READ_ONLY")
        if not self.one_way():
            raise ValueError("CONFIRMED_ONE_WAY_MODE_REQUIRED")
        contract = self.gateway.get_contract_by_symbol(req.symbol)
        if not contract or req.exchange != Exchange.GLOBAL:
            raise ValueError("INVALID_CONTRACT")
        symbol = contract.name
        rules = self.rules[symbol]
        if rules["status"] != "TRADING":
            raise ValueError("CONTRACT_NOT_TRADING")
        filters = {f["filterType"]: f for f in rules["filters"]}
        lot = filters["MARKET_LOT_SIZE" if req.type == OrderType.MARKET else "LOT_SIZE"]
        quantity = Decimal(str(req.volume))
        if (
            not quantity.is_finite()
            or quantity < Decimal(lot["minQty"])
            or quantity > Decimal(lot["maxQty"])
            or quantity % Decimal(lot["stepSize"])
        ):
            raise ValueError("INVALID_QUANTITY_STEP_OR_RANGE")
        if req.type != OrderType.MARKET:
            price = Decimal(str(req.price))
            pf = filters["PRICE_FILTER"]
            if (
                not price.is_finite()
                or price < Decimal(pf["minPrice"])
                or price > Decimal(pf["maxPrice"])
                or price % Decimal(pf["tickSize"])
            ):
                raise ValueError("INVALID_PRICE_TICK_OR_RANGE")
            minimum = Decimal(filters.get("MIN_NOTIONAL", {}).get("notional", "0"))
            if price * quantity < minimum:
                raise ValueError("BELOW_MIN_NOTIONAL")

        return symbol

    def query_history(self, req):
        proxy = None
        if self.rest.proxy_host and self.rest.proxy_port:
            proxy = f"http://{self.rest.proxy_host}:{self.rest.proxy_port}"
        with httpx.Client(base_url="https://fapi.binance.com", proxy=proxy, trust_env=False) as client:
            return query_klines(req, self.gateway, client)


def attach(gate, update, snapshots, collector, finish, position_complete):
    from .gateways import after, before

    pm = gate.portfolio = Portfolio(gate)
    name = gate.gateway_name
    rest = gate.rest_api
    user = gate.user_api
    before(gate, "connect", lambda p: pm.connect(p["setting"]))
    after(rest, "on_query_um_contract", lambda p: pm.restore(p["data"]))
    gate.track_trade_history = pm.track_trade_history
    history = gate.query_history
    gate.query_history = lambda req: (
        pm.query_history(req) if get_market_type(req.symbol) == MarketType.UM else history(req)
    )
    update(
        data_delivery="private_ws_and_rest_reconciliation_15_seconds",
        recovery_scope="tracked_um_orders_and_symbol_trade_cursors",
    )
    lock = RLock()

    def failure(*args):
        pm.hedged = None
        update(
            hedged=None,
            state="DISCONNECTED",
            authenticated=False,
            account_initialized=False,
            positions_initialized=False,
            orders_initialized=False,
            error_code="BINANCE_REQUEST_ERROR",
        )

    rest.on_error = rest.on_failed = failure

    # Bootstrap against the public futures clock, without sending account credentials.
    def query_time():
        rest.um_client.add_request(
            "GET", "/fapi/v1/time", callback=rest.on_query_time, on_failed=failure, on_error=failure
        )

    rest.query_time = query_time

    def account():
        token = snapshots.begin(name, "accounts")

        def receive(data, request):
            with lock:
                if not snapshots.is_current(name, "accounts", token):
                    return
                rows = {}
                collector.snapshot_rows = {"accounts": rows}
                try:
                    pm.on_query_account(data, request)
                    pm.account_normal = data["accountStatus"] == "NORMAL"
                    update(network=True, authenticated=True)
                    update(
                        account_initialized=finish("accounts", token, rows),
                        account_initialized_at=datetime.now(timezone.utc).isoformat(),
                    )
                finally:
                    collector.snapshot_rows = None

        rest.add_request("GET", "/papi/v1/account", callback=receive)

        def mode(data, request):
            if snapshots.is_current(name, "accounts", token):
                value = data.get("dualSidePosition")
                pm.hedged = value if type(value) is bool else None
                pm.mode_at = time.monotonic()
                update(hedged=pm.hedged)

        def mode_unknown(*_):
            if snapshots.is_current(name, "accounts", token):
                pm.hedged = None
                update(hedged=None)

        rest.add_request(
            "GET",
            "/papi/v1/um/positionSide/dual",
            callback=mode,
            on_failed=mode_unknown,
            on_error=mode_unknown,
        )

    # Only whole-portfolio collateral equity belongs in the trading snapshot.
    rest.query_account = gate.query_account = account
    gate.query_position = rest.query_position
    native_position = gate.on_position

    def position(item):
        side = getattr(collector, "side", "BOTH")
        if side != "BOTH":
            item.direction = Direction[side]
            item.volume = abs(item.volume)
            item.__post_init__()
        native_position(item)

    gate.on_position = position
    enqueue = rest.add_request
    batches = {}

    def submit(method, path, callback, **kwargs):
        if method in ("POST", "DELETE") and path == "/papi/v1/um/order":
            params = kwargs["params"]
            if method == "DELETE":
                params["origClientOrderId"] = params["origClientOrderId"].removeprefix(params["symbol"] + ":")
            client = params.get("newClientOrderId") or params["origClientOrderId"]
            key = params["symbol"] + ":" + client

            def uncertain(*args):
                pm.mark_uncertain(key)

            kwargs.update(on_failed=uncertain, on_error=uncertain)

            def callback(data, _):
                if {
                    "status",
                    "side",
                    "type",
                    "origQty",
                    "executedQty",
                    "symbol",
                    "clientOrderId",
                } <= data.keys() and pm.order_key(data) == key:
                    pm.accept_order(data, "rest")
                else:
                    pm.query_one(params["symbol"], client)

        if path.endswith(("/positionRisk", "/openOrders")):
            market = path.split("/")[3]
            positions = path.endswith("/positionRisk")
            table = "positions" if positions else "orders"
            with lock:
                if market == "um":
                    batches[table] = (snapshots.begin(name, table), {}, set())
                token, rows, done = batches[table]
            original = callback

            def callback(data, request):
                with lock:
                    if not snapshots.is_current(name, table, token):
                        return
                    if not isinstance(data, list):
                        raise ValueError("INVALID_PORTFOLIO_RESPONSE")
                    if not positions and any(
                        not gate.get_contract_by_name(d["symbol"], MarketType(market))
                        or (
                            (d["type"], d["timeInForce"]) not in ORDERTYPE_BINANCE2VT
                            and not (market == "um" and d["type"] == "LIMIT" and d["timeInForce"] == "GTX")
                        )
                        for d in data
                    ):
                        update(orders_initialized=False, error_code="UNSUPPORTED_OPEN_ORDER")
                        return
                    if positions:
                        if any(
                            d.get("positionSide", "BOTH") not in {"BOTH", "LONG", "SHORT"}
                            or not gate.get_contract_by_name(d["symbol"], MarketType(market))
                            for d in data
                            if float(d["positionAmt"])
                        ):
                            update(positions_initialized=False)
                            return
                        collector.snapshot_rows = {table: rows}
                        try:
                            for row in data:
                                collector.side = row.get("positionSide", "BOTH")
                                original([row], request)
                        finally:
                            collector.side = "BOTH"
                            collector.snapshot_rows = None
                    elif market == "um":
                        for row in data:
                            pm.accept_order(row, "rest_open")
                    else:
                        original(data, request)
                    done.add(market)
                    update(
                        network=True,
                        authenticated=True,
                        **{f"{market}_{table}_at": datetime.now(timezone.utc).isoformat()},
                    )
                    if positions and len(done) == 2 and finish(table, token, rows):
                        position_complete(name, set(rows))
                        update(
                            positions_initialized=True,
                            positions_initialized_at=datetime.now(timezone.utc).isoformat(),
                        )
                    if not positions and len(done) == 3:
                        update(
                            orders_initialized=True,
                            orders_initialized_at=datetime.now(timezone.utc).isoformat(),
                        )

        return enqueue(method, path, callback=callback, **kwargs)

    rest.add_request = submit

    def refresh():
        with lock:
            pm.last_poll = time.monotonic()
            rest.query_account()
            rest.query_position()
            rest.query_order()
            pm.recover()

    def timer(_):
        if rest.active and pm.rules and time.monotonic() - pm.last_poll >= 15:
            refresh()

    after(gate, "process_timer_event", timer)

    def connected(_):
        update(network=True, user_stream_connected=True)
        refresh()

    after(user, "on_connected", connected)

    def lost(*args):
        update(user_stream_connected=False)
        failure()

    user.on_error = lost
    disconnected = user.on_disconnected

    def closed(code, message):
        lost()
        if rest.active and user.active:
            disconnected(code, message)

    user.on_disconnected = closed

    def expired():
        lost()
        user.stop()
        rest.user_stream_key = ""
        if rest.active:
            rest.start_user_stream()

    user.on_listen_key_expired = expired
    execution = user.on_order

    def stream_order(packet):
        pm.context.execution = packet["o"]
        try:
            execution(packet)
        finally:
            pm.context.execution = {}

    user.on_order = stream_order
    # Partial stream balances do not represent collateral-adjusted portfolio equity.
    last_change = 0

    def changed(packet):
        nonlocal last_change
        if time.monotonic() - last_change >= 1:
            last_change = time.monotonic()
            rest.query_account()
            rest.query_position()

    user.on_account = user.on_account_outbound = changed
    for api, flag in (
        (gate.um_md_api, "market_data_connected"),
        (gate.um_md_api.public_api, "market_depth_connected"),
        (gate.cm_md_api, "cm_market_data_connected"),
        (gate.margin_md_api, "margin_market_data_connected"),
    ):
        after(api, "on_connected", lambda _, flag=flag: update(network=True, **{flag: True}))
        after(api, "on_disconnected", lambda _, flag=flag: update(**{flag: False}))
        api.on_error = lambda *_, flag=flag: update(**{flag: False})
