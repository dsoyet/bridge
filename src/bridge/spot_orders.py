"""Native Spot order filters, stable client references and read-only reconciliation."""

from decimal import Decimal
from threading import RLock
from time import monotonic


class SpotOrders:
    def __init__(self, gateway):
        self.gateway = gateway
        self.api = gateway.rest_api
        self.rules = {}
        self.balances = {}
        self.account_at = None
        self.can_trade = False
        self.lock = RLock()
        self.latest = {}
        self.order_ids = {}
        self.pending = {}
        self.next_query = {}

    def contracts(self, data):
        self.rules = {row["symbol"]: row for row in data["symbols"]}

    def account(self, data):
        self.can_trade = data.get("canTrade") is True
        self.balances = {row["asset"]: Decimal(row["free"]) for row in data["balances"]}
        self.account_at = monotonic()

    def validate(self, req):
        contract = self.gateway.get_contract_by_symbol(req.symbol)
        if contract is None or contract.exchange != req.exchange:
            raise ValueError("SPOT_CONTRACT_UNAVAILABLE")
        rules = self.rules.get(contract.name)
        if rules is None or rules.get("status") != "TRADING" or not rules.get("isSpotTradingAllowed"):
            raise ValueError("SPOT_SYMBOL_NOT_TRADING")
        if self.account_at is None or monotonic() - self.account_at > 45:
            self.api.query_account()
            raise PermissionError("SPOT_ACCOUNT_DATA_NOT_FRESH")
        if not self.can_trade:
            raise PermissionError("SPOT_BROKER_ACCOUNT_NOT_TRADABLE")
        filters = {rule["filterType"]: rule for rule in rules["filters"]}
        for value, filter_name, lower, upper, increment in (
            (req.price, "PRICE_FILTER", "minPrice", "maxPrice", "tickSize"),
            (req.volume, "LOT_SIZE", "minQty", "maxQty", "stepSize"),
        ):
            native = filters[filter_name]
            low, high, step = (Decimal(native[key]) for key in (lower, upper, increment))
            if value < low or high and value > high or step and value % step:
                raise ValueError("SPOT_NATIVE_PRICE_OR_QUANTITY_RULE")
        notional = req.price * req.volume
        native_notional = filters.get("NOTIONAL", filters.get("MIN_NOTIONAL", {}))
        minimum = Decimal(native_notional.get("minNotional", "0"))
        maximum = Decimal(native_notional.get("maxNotional", "0"))
        if notional < minimum or maximum and notional > maximum:
            raise ValueError("SPOT_NATIVE_NOTIONAL_RULE")
        side = "BUY" if req.direction.name == "LONG" else "SELL"
        asset, required = (
            (rules["quoteAsset"], notional) if side == "BUY" else (rules["baseAsset"], req.volume)
        )
        if self.balances.get(asset, Decimal(0)) < required:
            raise PermissionError("SPOT_INSUFFICIENT_FREE_BALANCE")
        return contract.name

    def query(self, params, key):
        return self.api.add_request(
            "GET",
            "/api/v3/order",
            params=params,
            data={"signed": True},
            callback=lambda data, _: self.observe(key, data),
            on_failed=lambda code, request: self.finish_query(key),
            on_error=lambda *args: self.finish_query(key),
        )

    def finish_query(self, key):
        with self.lock:
            self.pending.pop(key, None)

    def observe(self, key, data):
        with self.lock:
            if self.latest.get(key) in {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}:
                return
            self.latest[key] = data.get("status")
            self.pending.pop(key, None)
            if data.get("orderId") is not None:
                self.order_ids[key] = data["orderId"]

    def open_orders(self, rows):
        for row in rows:
            self.observe(row["symbol"] + ":" + row["clientOrderId"], row)

    def cancel_key(self, order):
        contract = self.gateway.get_contract_by_symbol(order.symbol)
        if contract is None:
            raise ValueError("SPOT_CONTRACT_UNAVAILABLE")
        with self.lock:
            order_id = self.order_ids.get(contract.name + ":" + order.orderid)
        if order_id is None:
            self.api.query_order()
            raise ValueError("SPOT_BROKER_ORDER_ID_NOT_AVAILABLE")
        return f"{contract.name}:#{order_id}"

    def bind_cancel(self, params):
        client = params.get("origClientOrderId")
        if client:
            with self.lock:
                params["orderId"] = self.order_ids[params["symbol"] + ":" + client]

    def report(self, packet):
        row = packet.get("event", {})
        if row.get("e") == "executionReport":
            client = row.get("C") or row["c"]
            data = dict(orderId=row["i"], status=row["X"])
            self.observe(row["s"] + ":" + client, data)
            self.observe(row["s"] + ":#" + str(row["i"]), data)

    def reconcile_intent(self, key, action, vt_orderid=None):
        symbol, reference = key.split(":", 1)
        with self.lock:
            status = {
                "NEW": "ACCEPTED",
                "PARTIALLY_FILLED": "PARTIALLY_FILLED",
                "FILLED": "FILLED",
                "CANCELED": "CANCELLED",
                "REJECTED": "REJECTED",
                "EXPIRED": "REJECTED",
            }.get(self.latest.get(key))
            if status and (action == "submit" or status in {"FILLED", "CANCELLED", "REJECTED"}):
                return status, vt_orderid or self.gateway.gateway_name + "." + reference
            now = monotonic()
            if now < self.next_query.get(key, 0) or key in self.pending:
                return None
            self.next_query[key] = now + 10
            self.pending[key] = True
        lookup = {"orderId": reference[1:]} if reference.startswith("#") else {"origClientOrderId": reference}
        if self.query({"symbol": symbol} | lookup, key) is None:
            self.finish_query(key)
        return None
