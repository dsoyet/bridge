"""PAPI UM adapter: native vn.py data/OMS/RPC, bounded REST and private WS."""

import hashlib
import json
import math
import time
import uuid
from collections import Counter
from concurrent.futures import Future, TimeoutError
from datetime import datetime, timezone
from decimal import Decimal
from threading import RLock

import httpx
from vnpy.trader.constant import Direction, Exchange, Offset, OrderType, Status
from vnpy.trader.event import EVENT_TIMER
from vnpy.trader.object import AccountData, PositionData, OrderData, TradeData
from vnpy_binance.linear_gateway import (
    BinanceLinearGateway,
    RestApi,
    UserApi,
    generate_datetime,
    STATUS_BINANCE2VT,
    ORDERTYPE_BINANCE2VT,
)

from .binance_history import query_klines
from .income import IncomeError, PATH as INCOME_PATH

PAPI = "https://papi.binance.com"
PUBLIC = "https://fapi.binance.com"
READ_PATHS = {
    "/fapi/v1/time",
    "/fapi/v1/exchangeInfo",
    "/papi/v1/account",
    "/papi/v1/um/positionRisk",
    "/papi/v1/um/openOrders",
    "/papi/v1/um/order",
    "/papi/v1/um/userTrades",
    "/papi/v1/um/positionSide/dual",
    INCOME_PATH,
}
TERMINAL = {"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"}
TRADE_PAGE_SIZE = 1000
TRADE_INITIAL_WINDOW_MS = 24 * 60 * 60 * 1000


def offset_for(side, position_side, reduce=False):
    if position_side == "LONG":
        return Offset.OPEN if side == "BUY" else Offset.CLOSE
    if position_side == "SHORT":
        return Offset.OPEN if side == "SELL" else Offset.CLOSE
    return Offset.CLOSE if reduce else Offset.NONE


class PortfolioRestApi(RestApi):
    def __init__(self, gateway):
        super().__init__(gateway)
        self.pending = set()
        self.pending_lock = RLock()
        self.last_keepalive = 0

    def start(self, n=1):
        super().start(n)

    def stop(self):
        super().stop()
        pool = getattr(self, "pool", None)
        if pool:
            pool.close()
            pool.join()

    def allowed(self, method, path):
        method = method.upper()
        if method == "GET" and path in READ_PATHS:
            return
        if path == "/papi/v1/listenKey" and method in {"POST", "PUT", "DELETE"}:
            return
        if path == "/papi/v1/um/order" and method in {"POST", "DELETE"}:
            self.gateway.require_trading()
            return
        raise PermissionError("PORTFOLIO_ENDPOINT_DISABLED")

    def add_request(self, method, path, *args, **kwargs):
        self.allowed(method, path)
        # Writes are never deduplicated by URL; only reads/connection maintenance.
        key = (method, path, json.dumps(kwargs.get("params") or {}, sort_keys=True))
        with self.pending_lock:
            if method == "GET" and key in self.pending:
                return None
            self.pending.add(key)
        try:
            request = super().add_request(method, path, *args, **kwargs)
            request.portfolio_pending_key = key
            return request
        except BaseException:
            with self.pending_lock:
                self.pending.discard(key)
            raise

    def request(self, *args, **kwargs):
        raise PermissionError("PORTFOLIO_SYNC_REQUEST_DISABLED")

    def process_request(self, request, session):
        key = getattr(
            request,
            "portfolio_pending_key",
            (
                request.method,
                request.path,
                json.dumps(request.params or {}, sort_keys=True),
            ),
        )

        class BoundedSession:
            def request(self, *args, **kwargs):
                return session.request(*args, timeout=10, **kwargs)

        try:
            super().process_request(request, BoundedSession())
        finally:
            with self.pending_lock:
                self.pending.discard(key)

    def make_full_url(self, path):
        return (PAPI if path.startswith("/papi/") else PUBLIC) + path

    def sign(self, request):
        self.allowed(request.method, request.path)
        if request.path == "/papi/v1/listenKey":
            request.headers = {"X-MBX-APIKEY": self.key}
            return request
        if request.path.startswith("/papi/"):
            request.params = dict(request.params or {}, recvWindow=5000)
            return super().sign(request)
        return request

    def query_account(self):
        self.add_request("GET", "/papi/v1/account", callback=self.on_query_account)

    def income_page(self, start, end, limit, *, symbol=None, income_type=None):
        result = Future()

        def failed(code, request):
            cooldown = 0
            if code in (418, 429):
                try:
                    cooldown = min(86400, max(60, int(request.response.headers.get("Retry-After", 60))))
                except (AttributeError, TypeError, ValueError):
                    cooldown = 120
            result.set_exception(IncomeError(f"INCOME_HTTP_{int(code)}", cooldown))

        def error(*args):
            result.set_exception(IncomeError("INCOME_TRANSPORT_ERROR"))

        params = dict(startTime=start, endTime=end, limit=limit)
        if symbol is not None:
            params["symbol"] = symbol
        if income_type is not None:
            params["incomeType"] = income_type
        if self.add_request("GET", INCOME_PATH, params=params,
                            callback=lambda data, request: result.set_result(data),
                            on_failed=failed, on_error=error) is None:
            raise IncomeError("INCOME_REQUEST_PENDING")
        try:
            return result.result(timeout=25)
        except TimeoutError:
            raise IncomeError("INCOME_UPSTREAM_TIMEOUT") from None

    def query_position(self):
        self.add_request(
            "GET", "/papi/v1/um/positionRisk", callback=self.on_query_position
        )

    def query_order(self):
        self.add_request("GET", "/papi/v1/um/openOrders", callback=self.on_query_order)

    def query_one(self, symbol, client_id):
        self.add_request(
            "GET",
            "/papi/v1/um/order",
            params={"symbol": symbol, "origClientOrderId": client_id},
            callback=lambda data, request: self.gateway.accept_order(
                data, "rest_query"
            ),
            on_failed=self.order_query_failed,
            extra={"key": symbol + ":" + client_id},
        )

    def order_query_failed(self, code, request):
        # Not-found is NOT proof of rejection. Keep uncertainty and block new orders.
        self.gateway.mark_uncertain(request.extra or {}, "QUERY_NOT_CONFIRMED")
        self.on_failed(code, request)

    def query_mode(self):
        self.add_request("GET", "/papi/v1/um/positionSide/dual", callback=self.on_mode)

    def on_mode(self, data, request):
        if type(data.get("dualSidePosition")) is not bool:
            raise ValueError("INVALID_POSITION_MODE")
        self.gateway.hedged = data["dualSidePosition"]

    def on_query_contract(self, data, request):
        self.gateway.rules = {row["symbol"]: row for row in data["symbols"]}
        super().on_query_contract(data, request)
        self.query_mode()
        self.gateway.recover()

    def on_query_order(self, data, request):
        active = set()
        for row in data:
            self.gateway.accept_order(row, "rest_open")
            active.add(self.gateway.order_key(row))
        # Resolve absent orders individually, never infer canceled from absence.
        for key, row in list(self.gateway.records["orders"].items()):
            if key not in active and row.get("status") not in TERMINAL:
                self.gateway.mark_uncertain({"key": key}, "ORDER_MISSING_FROM_OPEN_SNAPSHOT")
                self.query_one(row["symbol"], row["clientOrderId"])

    def query_trades(self, symbol, from_id=None, *, continuation=False):
        gateway = self.gateway
        with gateway.record_lock:
            if symbol in gateway.trade_history_inflight and not continuation:
                return
            gateway.trade_history_inflight.add(symbol)
        params = {"symbol": symbol, "limit": TRADE_PAGE_SIZE}
        if from_id is not None:
            params["fromId"] = from_id
        else:
            params["endTime"] = int(time.time() * 1000)
            params["startTime"] = params["endTime"] - TRADE_INITIAL_WINDOW_MS
        try:
            self.add_request(
                "GET",
                "/papi/v1/um/userTrades",
                params=params,
                callback=self.on_trades,
                on_failed=lambda status, req: gateway.trade_history_failed(
                    req.extra["symbol"], f"TRADE_HISTORY_HTTP_{status}"
                ),
                on_error=lambda _, exc, __, req: gateway.trade_history_failed(
                    req.extra["symbol"], type(exc).__name__
                ),
                extra={"symbol": symbol, "from_id": from_id, "start_ms": params.get("startTime")},
            )
        except Exception:
            gateway.trade_history_failed(symbol, "TRADE_HISTORY_QUEUE_FAILED")
            raise

    def on_trades(self, data, request):
        symbol = request.extra["symbol"]
        gateway = self.gateway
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
            gateway.accept_trade(dict(row, symbol=symbol), "rest_recovery")
        with gateway.record_lock:
            if (start := request.extra.get("start_ms")) is not None:
                # No trades means there is no cursor. A later poll will use a new
                # rolling window, so its lower bound must also move forward.
                bounds = gateway.records.setdefault("trade_history_start_ms", {})
                if symbol not in gateway.records["cursors"]:
                    bounds[symbol] = start
            if ids:
                cursors = gateway.records["cursors"]
                cursors[symbol] = max(cursors.get(symbol, -1), next_id - 1)
            gateway.persist_records()
            if len(data) < TRADE_PAGE_SIZE:
                gateway.trade_sync.add(symbol)
                gateway.trade_history_inflight.discard(symbol)
                gateway.trade_history_errors.pop(symbol, None)
                gateway.trade_history_last_sync[symbol] = datetime.now(timezone.utc).isoformat()
                return
        self.query_trades(symbol, next_id, continuation=True)

    def start_user_stream(self):
        if not self.gateway.closing:
            self.add_request(
                "POST", "/papi/v1/listenKey", callback=self.on_start_user_stream
            )

    def on_start_user_stream(self, data, request):
        self.user_stream_key = data["listenKey"]
        self.last_keepalive = time.monotonic()
        api = self.gateway.user_api
        if api.active:
            # Native WebsocketClient reconnect loop uses host on each run iteration.
            api.host = "wss://fstream.binance.com/pm/ws/" + self.user_stream_key
            if api.wsapp:
                api.wsapp.url = api.host
        else:
            api.connect(
                "wss://fstream.binance.com/pm/ws/" + self.user_stream_key,
                self.proxy_host,
                self.proxy_port,
            )

    def keep_user_stream(self):
        if self.user_stream_key and time.monotonic() - self.last_keepalive >= 1500:
            self.last_keepalive = time.monotonic()
            self.add_request("PUT", "/papi/v1/listenKey", callback=lambda *args: None)

    def mutation_failed(self, code, request):
        params = request.extra or {}
        provider = None
        try:
            provider = request.response.json().get("code")
        except (ValueError, AttributeError):
            pass
        if (
            request.method == "POST"
            and code < 500
            and provider not in {-1006, -1007, -2010}
        ):
            row = self.gateway.records["orders"].get(params.get("key"))
            if row and row.get("status") == "PENDING":
                self.gateway.accept_order(
                    dict(row, status="REJECTED"), "rest_rejection"
                )
        else:
            self.gateway.mark_uncertain(params, "MUTATION_NOT_CONFIRMED")
        self.gateway.write_log(
            f"PAPI order response HTTP {code}; provider code {provider}"
        )
        row = self.gateway.records["orders"].get(params.get("key"))
        if row and row.get("status") not in TERMINAL:
            self.query_one(row["symbol"], row["clientOrderId"])

    def mutation_error(self, *args):
        request = args[-1]
        params = request.extra or {}
        self.gateway.mark_uncertain(params, "MUTATION_TRANSPORT_UNCERTAIN")
        row = self.gateway.records["orders"].get(params.get("key"))
        if row:
            self.query_one(row["symbol"], row["clientOrderId"])

    def on_query_account(self, data, request):
        equity = float(data["accountEquity"])
        available_raw = data.get("totalAvailableBalance")
        available = (
            float(available_raw) if available_raw not in (None, "") else math.nan
        )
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
            "available_status": "provided"
            if math.isfinite(available)
            else "unavailable",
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

    def on_query_position(self, data, request):
        positions = []
        for row in data:
            amount = float(row["positionAmt"])
            contract = self.gateway.get_contract_by_name(row["symbol"])
            if not contract:
                if amount:
                    raise ValueError("PORTFOLIO_UNKNOWN_POSITION_CONTRACT")
                continue
            side = row["positionSide"]
            direction = {
                "BOTH": Direction.NET,
                "LONG": Direction.LONG,
                "SHORT": Direction.SHORT,
            }[side]
            position = PositionData(
                symbol=contract.symbol,
                exchange=Exchange.GLOBAL,
                direction=direction,
                volume=amount if side == "BOTH" else abs(amount),
                price=float(row["entryPrice"]),
                pnl=float(row["unRealizedProfit"]),
                gateway_name=self.gateway_name,
            )
            position.extra = {
                "position_side": side,
                "signed_quantity": amount,
                "quantity_unit": "exchange_positionAmt_base_asset",
                "mark_price": float(row["markPrice"]),
                "source_update_time": row.get("updateTime"),
                "received_at": datetime.now(timezone.utc).isoformat(),
                "scope": "um_only",
                "delivery": "polling_15_seconds",
            }
            positions.append(position)
        for position in positions:
            self.gateway.on_position(position)


class PortfolioUserApi(UserApi):
    def on_connected(self):
        self.gateway.stream_connected = True
        self.gateway.recover()
        self.gateway.write_log("PAPI private stream connected; recovery requested")

    def on_disconnected(self, status_code, msg):
        self.gateway.stream_connected = False
        self.gateway.trade_sync.clear()
        self.gateway.write_log(f"PAPI private stream disconnected: {status_code}")
        if not self.gateway.closing:
            self.gateway.rest_api.start_user_stream()

    def on_packet(self, packet):
        event = packet.get("e")
        if event == "listenKeyExpired":
            self.gateway.stream_connected = False
            self.gateway.rest_api.start_user_stream()
        elif event == "ORDER_TRADE_UPDATE" and packet.get("fs") == "UM":
            row = packet["o"]
            order = dict(
                symbol=row["s"],
                clientOrderId=row["c"],
                orderId=row["i"],
                side=row["S"],
                positionSide=row.get("ps", "BOTH"),
                type=row["o"],
                timeInForce=row["f"],
                price=row["p"],
                origQty=row["q"],
                executedQty=row["z"],
                status=row["X"],
                updateTime=row.get("T", packet["E"]),
                time=packet["E"],
                reduceOnly=row.get("R", False),
            )
            self.gateway.accept_order(order, "private_ws")
            if row.get("x") == "TRADE" and float(row["l"]) > 0:
                self.gateway.accept_trade(
                    dict(
                        symbol=row["s"],
                        clientOrderId=row["c"],
                        orderId=row["i"],
                        id=row["t"],
                        side=row["S"],
                        positionSide=row.get("ps", "BOTH"),
                        price=row["L"],
                        qty=row["l"],
                        time=row.get("T", packet["E"]),
                        commission=row.get("n"),
                        commissionAsset=row.get("N"),
                        realizedPnl=row.get("rp"),
                    ),
                    "private_ws",
                )
            self.gateway.rest_api.query_account()
            self.gateway.rest_api.query_position()
        elif event == "ACCOUNT_UPDATE" and packet.get("fs") == "UM":
            # Full snapshots prevent partial WS balance payloads overwriting total equity.
            self.gateway.rest_api.query_account()
            self.gateway.rest_api.query_position()


class BinancePortfolioGateway(BinanceLinearGateway):
    default_name = "BINANCE_PORTFOLIO"

    def __init__(self, event_engine, gateway_name=default_name):
        super().__init__(event_engine, gateway_name)
        self.rest_api = PortfolioRestApi(self)
        self.user_api = PortfolioUserApi(self)
        self.last_poll = 0
        self.last_explicit_trade_track = float("-inf")
        self.closing = False
        self.stream_connected = False
        self.hedged = None
        self.trading_enabled = False
        self.rules = {}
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

    def require_trading(self):
        if not self.trading_enabled:
            raise PermissionError("PORTFOLIO_READ_ONLY")
        self.policy.trading()

    def persist_records(self):
        if self.journal:
            temporary = self.journal.with_suffix(".tmp")
            temporary.write_text(
                json.dumps(self.records, ensure_ascii=False), encoding="utf-8"
            )
            temporary.replace(self.journal)

    def connect(self, setting):
        if setting["Server"] != "REAL":
            raise ValueError("PORTFOLIO_REAL_ENDPOINT_ONLY")
        self.closing = False
        self.trading_enabled = setting.get("Enable Portfolio Trading", False) is True
        from vnpy.trader import utility

        self.journal = utility.TEMP_DIR / ("portfolio-" + self.gateway_name + ".json")
        identity = hashlib.sha256(setting["API Key"].encode()).hexdigest()
        if self.journal.exists():
            restored = json.loads(self.journal.read_text(encoding="utf-8"))
            if restored.get("identity") != identity:
                raise ValueError("PORTFOLIO_JOURNAL_ACCOUNT_MISMATCH")
            self.records = restored
            self.uncertain.update(self.order_key(row) for row in self.records["orders"].values()
                                  if row.get("status") == "PENDING")
        else:
            self.records["identity"] = identity
        self.rest_api.connect(
            setting["API Key"],
            setting["API Secret"],
            "REAL",
            setting["Proxy Host"],
            setting["Proxy Port"],
        )
        self.md_api.connect(
            "REAL",
            setting["Kline Stream"] == "True",
            setting["Proxy Host"],
            setting["Proxy Port"],
        )
        self.event_engine.register(EVENT_TIMER, self.process_timer_event)
        self.last_poll = time.monotonic()

    def process_timer_event(self, event):
        self.md_api.subscribe_new_channels()
        self.rest_api.keep_user_stream()
        if self.symbol_contract_map and time.monotonic() - self.last_poll >= 15:
            self.last_poll = time.monotonic()
            self.rest_api.query_mode()
            if not self.user_api.active:
                self.rest_api.start_user_stream()
            self.recover()

    def recover(self):
        if not self.symbol_contract_map:
            return
        with self.record_lock:
            orders = list(self.records["orders"].values())
            trades = list(self.records["trades"].values())
        for row in orders:
            self.emit_order(row, "local_recovery")
        for row in trades:
            self.accept_trade(row, "local_recovery")
        self.rest_api.query_account()
        self.rest_api.query_position()
        self.rest_api.query_order()
        with self.record_lock:
            tracked = {symbol: self.records["cursors"].get(symbol) for symbol in self.tracked_trade_symbols()}
        for symbol, cursor in sorted(tracked.items()):
            self.rest_api.query_trades(symbol, cursor + 1 if cursor is not None else None)

    def tracked_trade_symbols(self):
        return (
            set(self.records.get("tracked_trade_symbols", ()))
            | set(self.records["cursors"])
            | {r["symbol"] for r in self.records["orders"].values()}
            | {r["symbol"] for r in self.records["trades"].values()}
        )

    def track_trade_history(self, contract):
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
        self.rest_api.query_trades(contract.name, cursor + 1 if cursor is not None else None)

    def trade_history_failed(self, symbol, error):
        with self.record_lock:
            self.trade_history_inflight.discard(symbol)
            self.trade_history_errors[symbol] = error

    def trade_history_status(self):
        with self.record_lock:
            by_symbol = {}
            for symbol in sorted(self.tracked_trade_symbols()):
                contract = self.get_contract_by_name(symbol)
                if contract is None:
                    continue
                count = self.emitted_trade_counts[symbol]
                error = self.trade_history_errors.get(symbol)
                synchronized = symbol in self.trade_sync and not error
                state = "failed" if error else (
                    "synchronized" if count else "synchronized_empty"
                ) if synchronized else "partial" if count else "not_synchronized"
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

    def mark_uncertain(self, params, reason):
        key = params.get("key")
        if key:
            self.uncertain.add(key)
        self.write_log(reason + "; no automatic order resubmission")

    def accept_order(self, row, source):
        row = dict(row)
        key = self.order_key(row)
        with self.record_lock:
            previous = self.records["orders"].get(key)
            if previous:
                if float(row.get("executedQty", 0)) < float(
                    previous.get("executedQty", 0)
                ):
                    return
                if previous.get("status") in TERMINAL and row["status"] not in TERMINAL:
                    return
                if (
                    int(row.get("updateTime", row.get("time", 0)))
                    < int(previous.get("updateTime", previous.get("time", 0)))
                    and previous.get("status") != "PENDING"
                ):
                    return
            self.records["orders"][key] = row
            self.uncertain.discard(key)
            self.persist_records()
            self.emit_order(row, source)

    def emit_order(self, row, source):
        contract = self.get_contract_by_name(row["symbol"])
        if not contract:
            return
        kind = ORDERTYPE_BINANCE2VT.get((row["type"], row.get("timeInForce", "GTC")))
        if row["type"] == "MARKET":
            kind = OrderType.MARKET
        if not kind:
            if row.get("timeInForce") == "GTX":
                kind = OrderType.LIMIT
            else:
                return
        status = STATUS_BINANCE2VT.get(row["status"])
        if row["status"] == "PENDING":
            status = Status.SUBMITTING
        if row["status"] == "EXPIRED_IN_MATCH":
            status = Status.CANCELLED
        if status is None:
            return
        order = OrderData(
            symbol=contract.symbol,
            exchange=Exchange.GLOBAL,
            orderid=self.order_key(row),
            type=kind,
            direction=Direction.LONG if row["side"] == "BUY" else Direction.SHORT,
            offset=offset_for(
                row["side"],
                row.get("positionSide", "BOTH"),
                row.get("reduceOnly", False),
            ),
            price=float(row.get("price", 0)),
            volume=float(row["origQty"]),
            traded=float(row.get("executedQty", 0)),
            status=status,
            datetime=generate_datetime(
                row.get("updateTime", row.get("time", int(time.time() * 1000)))
            ),
            gateway_name=self.gateway_name,
        )
        order.extra = {
            "exchange_order_id": str(row.get("orderId", "")),
            "client_order_id": row["clientOrderId"],
            "position_side": row.get("positionSide", "BOTH"),
            "source": source,
            "uncertain": self.order_key(row) in self.uncertain,
        }
        self.on_order(order)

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
                        if r["symbol"] == row["symbol"]
                        and str(r.get("orderId")) == str(row["orderId"])
                    ),
                    None,
                )
                if match:
                    client = match["clientOrderId"]
            contract = self.get_contract_by_name(row["symbol"])
            if not contract:
                raise ValueError("PORTFOLIO_UNKNOWN_TRADE_CONTRACT")
            direction = Direction.LONG if row["side"] == "BUY" else Direction.SHORT
            trade = TradeData(
                symbol=contract.symbol,
                exchange=Exchange.GLOBAL,
                orderid=f'{row["symbol"]}:{client}' if client else f'{row["symbol"]}:exchange:{row["orderId"]}',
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
            self.on_trade(trade)

    def query_account(self):
        self.rest_api.query_account()

    def query_position(self):
        self.rest_api.query_position()

    def send_order(self, req):
        params = self.prepare_order(req)
        return self.place_prepared_order(params, "ct" + uuid.uuid4().hex[:28])

    def prepare_order(self, req):
        self.require_trading()
        if (
            hasattr(self, "central_status")
            and self.central_status()["state"] != "READY"
        ):
            raise RuntimeError("PORTFOLIO_ACCOUNT_NOT_READY")
        if not self.stream_connected or self.hedged is None or self.uncertain:
            raise RuntimeError("PORTFOLIO_STREAM_MODE_OR_RECOVERY_NOT_READY")
        contract = self.get_contract_by_symbol(req.symbol)
        if not contract or req.exchange != Exchange.GLOBAL:
            raise ValueError("INVALID_CONTRACT")
        symbol = contract.name
        if req.direction not in {Direction.LONG, Direction.SHORT}:
            raise ValueError("INVALID_DIRECTION")
        if req.type not in {
            OrderType.LIMIT,
            OrderType.MARKET,
            OrderType.FAK,
            OrderType.FOK,
        }:
            raise ValueError("UNSUPPORTED_ORDER_TYPE")
        if self.hedged and req.offset not in {Offset.OPEN, Offset.CLOSE}:
            raise ValueError("HEDGE_MODE_REQUIRES_OPEN_OR_CLOSE")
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
        side = "BUY" if req.direction == Direction.LONG else "SELL"
        position_side = "BOTH"
        if self.hedged:
            position_side = (
                ("LONG" if side == "BUY" else "SHORT")
                if req.offset == Offset.OPEN
                else ("SHORT" if side == "BUY" else "LONG")
            )
        params = {
            "symbol": symbol,
            "side": side,
            "positionSide": position_side,
            "quantity": format(quantity, "f"),
            "type": "MARKET" if req.type == OrderType.MARKET else "LIMIT",
            "newOrderRespType": "RESULT",
        }
        if not self.hedged and req.offset == Offset.CLOSE:
            params["reduceOnly"] = "true"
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
            params["price"] = format(price, "f")
            params["timeInForce"] = {
                OrderType.LIMIT: "GTC",
                OrderType.FAK: "IOC",
                OrderType.FOK: "FOK",
            }[req.type]
            if (getattr(req, "extra", None) or {}).get("post_only"):
                if req.type != OrderType.LIMIT:
                    raise ValueError("POST_ONLY_LIMIT_REQUIRED")
                params["timeInForce"] = "GTX"
            minimum = Decimal(filters.get("MIN_NOTIONAL", {}).get("notional", "0"))
            if price * quantity < minimum and req.offset != Offset.CLOSE:
                raise ValueError("BELOW_MIN_NOTIONAL")
        return params

    def place_prepared_order(self, params, client):
        self.require_trading()
        if not self.stream_connected or self.hedged is None or self.uncertain:
            raise RuntimeError("PORTFOLIO_STREAM_MODE_OR_RECOVERY_NOT_READY")
        params = dict(params, newClientOrderId=client)
        row = dict(
            symbol=params["symbol"],
            clientOrderId=client,
            side=params["side"],
            positionSide=params["positionSide"],
            type=params["type"],
            timeInForce=params.get("timeInForce", "GTC"),
            price=params.get("price", "0"),
            origQty=params["quantity"],
            executedQty="0",
            status="PENDING",
            time=int(time.time() * 1000),
        )
        key = self.order_key(row)
        with self.record_lock:
            self.records["orders"][key] = row
            self.uncertain.add(key)
            self.persist_records()
            self.emit_order(row, "local_submit")
        self.rest_api.add_request(
            "POST",
            "/papi/v1/um/order",
            params=params,
            extra={"key": key},
            callback=lambda data, request: self.accept_order(data, "rest_submit"),
            on_failed=self.rest_api.mutation_failed,
            on_error=self.rest_api.mutation_error,
        )
        return self.gateway_name + "." + key

    def cancel_order(self, req):
        self.require_trading()
        row = self.records["orders"].get(req.orderid)
        if not row or self.get_contract_by_name(row["symbol"]).symbol != req.symbol:
            raise ValueError("UNKNOWN_OR_MISMATCHED_ORDER")
        self.rest_api.add_request(
            "DELETE",
            "/papi/v1/um/order",
            params={"symbol": row["symbol"], "origClientOrderId": row["clientOrderId"]},
            extra={"key": req.orderid},
            callback=lambda data, request: self.accept_order(data, "rest_cancel"),
            on_failed=self.rest_api.mutation_failed,
            on_error=self.rest_api.mutation_error,
        )

    def query_history(self, req):
        proxy = None
        if self.rest_api.proxy_host and self.rest_api.proxy_port:
            proxy = f"http://{self.rest_api.proxy_host}:{self.rest_api.proxy_port}"
        with httpx.Client(base_url=PUBLIC, proxy=proxy, trust_env=False) as client:
            return query_klines(req, self, client)

    def close(self):
        self.closing = True
        self.event_engine.unregister(EVENT_TIMER, self.process_timer_event)
        super().close()
        for api in (self.user_api, self.md_api, self.md_api.public_api):
            api.join()
