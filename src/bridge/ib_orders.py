"""IB order visibility and per-client order ownership."""

from copy import copy
from datetime import datetime
from decimal import Decimal
from functools import wraps
from itertools import count
from threading import Event, RLock

from .executions import ExecutionJournal


class IbOrders:
    def __init__(self, gateway, path):
        self.gateway = gateway
        self.api = gateway.api
        self.lock = RLock()
        self.open_ids = set()
        self.pending_scan = None
        self.references = {}
        self.native_clients = {}
        self.details = {}
        self.requests = {}
        self.request_ids = count(1_500_000_000)
        self.journal = ExecutionJournal(path, gateway.gateway_name) if path is not None else None

    def begin_open_orders(self):
        with self.lock:
            if self.pending_scan is not None:
                return False
            self.pending_scan = set()
            return True

    def reset_open_orders(self):
        with self.lock:
            self.pending_scan = None
            self.open_ids.clear()
            self.native_clients.clear()
            self.details.clear()
            for ready, _ in self.requests.values():
                ready.set()

    def finish_open_orders(self):
        with self.lock:
            if self.pending_scan is not None:
                self.open_ids = self.pending_scan
                self.pending_scan = None

    def active(self, order):
        with self.lock:
            return order.orderid in self.open_ids

    def observe_id(self, order_id):
        if order_id > 0:
            self.api.orderid = max(self.api.orderid, order_id)

    def resolve(self, vt_symbol):
        from vnpy.trader.constant import Exchange
        from vnpy_ib.ib_gateway import generate_ib_contract

        try:
            symbol, exchange = vt_symbol.rsplit(".", 1)
            wanted = generate_ib_contract(symbol, Exchange(exchange))
        except (ValueError, KeyError):
            return None
        with self.lock:
            if vt_symbol in self.details:
                return self.details[vt_symbol]
            if wanted is None or not self.api.status:
                return None
            reqid = next(self.request_ids)
            ready, rows = Event(), []
            self.requests[reqid] = ready, rows
            if "-" in symbol:
                self.api.reqid_symbol_map[reqid] = symbol
        try:
            self.api.client.reqContractDetails(reqid, wanted)
            if not ready.wait(4):
                return None
            with self.lock:
                contracts = {row.contract.conId: row for row in rows if row.contract.conId > 0}
                if len(contracts) != 1 or not self.api.status:
                    return None
                details = next(iter(contracts.values()))
                self.details[vt_symbol] = details
                return details
        finally:
            with self.lock:
                self.requests.pop(reqid, None)
                self.api.reqid_symbol_map.pop(reqid, None)

    def prepare(self, req, tif):
        from ibapi.order import Order
        from vnpy_ib.ib_gateway import DIRECTION_VT2IB

        details = self.resolve(req.vt_symbol)
        if details is None or not self.api.account:
            raise ValueError("IB_CONTRACT_OR_ACCOUNT_UNAVAILABLE")
        contract = copy(details.contract)
        from vnpy_ib.ib_gateway import EXCHANGE_VT2IB

        contract.exchange = EXCHANGE_VT2IB[req.exchange]
        tick = Decimal(str(details.minTick))
        minimum = Decimal(str(details.minSize))
        step = Decimal(str(details.sizeIncrement))
        if any(not value.is_finite() or value <= 0 or value > Decimal("1e12")
               for value in (tick, minimum, step)):
            raise ValueError("IB_NATIVE_ORDER_RULES_UNAVAILABLE")
        if req.price % tick or req.volume < minimum or (req.volume - minimum) % step:
            raise ValueError("IB_ORDER_DOES_NOT_MATCH_NATIVE_INCREMENTS")
        native = Order()
        native.action = DIRECTION_VT2IB[req.direction]
        native.account = self.api.account
        native.orderType = "LMT"
        native.totalQuantity = req.volume
        native.lmtPrice = float(req.price)
        native.tif = tif
        return contract, native, {"price_tick": str(tick), "quantity_step": str(step),
                                  "minimum_quantity": str(minimum), "currency": contract.currency}

    def place_prepared_order(self, params, reference):
        contract, native, _ = params
        with self.lock:
            if not self.api.status or native.account != self.api.account:
                raise RuntimeError("IB_SESSION_NOT_READY")
            self.api.orderid += 1
            native.orderId = self.api.orderid
            native.clientId = self.api.clientid
            native.orderRef = reference
            self.api.client.placeOrder(native.orderId, contract, native)

    def cancelable(self, order):
        with self.lock:
            ownership = self.native_clients.get(order.orderid)
            return self.api.status and ownership == (self.api.clientid, self.api.account) and self.active(order)

    def cancel(self, order):
        with self.lock:
            if not self.cancelable(order):
                raise PermissionError("IB_ORDER_NOT_OWNED_BY_CLIENT")
            self.gateway.cancel_order(order.create_cancel_request())

    def reconcile_intent(self, key, action):
        from vnpy.trader.constant import Status

        with self.lock:
            order_id = self.references.get(key) if action == "submit" else key
            order = self.api.orders.get(order_id) if order_id else None
        if order is None and self.journal and self.api.account:
            order = next((row for row in self.journal.history("orders", self.api.account)
                          if (getattr(row, "order_ref", None) if action == "submit" else row.orderid) == key), None)
        if order is None:
            return None
        outcome = {
            Status.NOTTRADED: "ACCEPTED", Status.PARTTRADED: "PARTIALLY_FILLED", Status.ALLTRADED: "FILLED",
            Status.CANCELLED: "CANCELLED", Status.REJECTED: "REJECTED",
        }.get(order.status)
        if outcome is not None and (action != "cancel" or outcome in {"CANCELLED", "FILLED", "REJECTED"}):
            return outcome, order.vt_orderid

    def execution_view(self, table):
        if not self.api.account:
            return []
        if table == "active_orders":
            with self.lock:
                return [row for row in self.api.orders.values() if row.is_active() and self.active(row)]
        return self.journal.history(table, self.api.account)


def instrument_ib_orders(gateway, path=None):
    from vnpy_ib.ib_gateway import DIRECTION_IB2VT, ORDERTYPE_IB2VT, STATUS_IB2VT

    state = IbOrders(gateway, path)
    gateway.ib_orders = state
    api = gateway.api
    def resolve_contract(vt_symbol):
        return api.contracts.get(vt_symbol) if state.resolve(vt_symbol) is not None else None

    gateway.resolve_contract = resolve_contract
    if state.journal:
        gateway.execution_view = state.execution_view
    original_open, original_status, original_exec = api.openOrder, api.orderStatus, api.execDetails
    original_next = api.nextValidId
    original_details, original_details_end = api.contractDetails, api.contractDetailsEnd

    def persist(method, table):
        @wraps(method)
        def observed(row):
            row.source_account = api.account
            row.source_market = "ib"
            if state.journal and api.account and (table != "orders" or hasattr(row, "source_order")):
                state.journal.record(table, [row])
            method(row)
        return observed

    gateway.on_order = persist(gateway.on_order, "orders")
    gateway.on_trade = persist(gateway.on_trade, "trades")

    def contract_details(reqId, contractDetails):
        with state.lock:
            pending = state.requests.get(reqId)
            if pending is not None:
                pending[1].append(copy(contractDetails))
        original_details(reqId, contractDetails)

    def contract_end(reqId):
        try:
            original_details_end(reqId)
        finally:
            with state.lock:
                pending = state.requests.get(reqId)
                if pending is not None:
                    pending[0].set()

    @wraps(original_next)
    def next_id(orderId):
        with state.lock:
            original_next(orderId)
            state.observe_id(orderId)

    @wraps(original_open)
    def open_order(orderId, ib_contract, ib_order, orderState, *, completed=False):
        with state.lock:
            state.observe_id(orderId)
            if ib_order.account != api.account:
                return
            external = ib_order.clientId != api.clientid or orderId <= 0
            if external and not ib_order.permId:
                return
            if ib_order.orderType not in ORDERTYPE_IB2VT or ib_order.action not in DIRECTION_IB2VT:
                gateway.write_log("IB received an order with a type or side unsupported by vnpy_ib")
                return
            key = f"external-{ib_order.permId}" if external else str(orderId)
            clean = copy(ib_order)
            try:
                datetime.strptime(clean.orderRef, "%Y-%m-%d %H:%M:%S")
            except (TypeError, ValueError):
                clean.orderRef = ""
            if not completed:
                state.open_ids.add(key)
                if state.pending_scan is not None:
                    state.pending_scan.add(key)
            old = api.orders.get(key)
            if old is not None:
                old.order_ref = ib_order.orderRef
            original_open(key, ib_contract, clean, orderState)
            order = api.orders.get(key)
            if order is not None:
                order.source_account = ib_order.account
                order.time_in_force = ib_order.tif
                order.source_order = "external" if external else "own_api_client"
                order.order_ref = ib_order.orderRef
                order.native_symbol = ib_contract.symbol
                order.contract_id = str(ib_contract.conId)
                order.perm_id = str(ib_order.permId) if ib_order.permId else None
                if not external:
                    if not completed:
                        state.native_clients[key] = api.clientid, api.account
                    if ib_order.orderRef:
                        state.references[ib_order.orderRef] = key
                raw_status = (orderState.completedStatus if completed else None) or orderState.status
                native_status = STATUS_IB2VT.get(raw_status)
                if native_status is not None:
                    order.status = native_status
                if completed:
                    state.open_ids.discard(key)
                    if state.pending_scan is not None:
                        state.pending_scan.discard(key)
                gateway.on_order(copy(order))

    @wraps(original_status)
    def order_status(orderId, status, filled, remaining, avgFillPrice, permId, parentId,
                     lastFillPrice, clientId, whyHeld, mktCapPrice):
        with state.lock:
            state.observe_id(orderId)
            key = orderId if clientId == api.clientid and orderId > 0 else f"external-{permId}"
            original_status(key, status, filled, remaining, avgFillPrice, permId, parentId,
                            lastFillPrice, clientId, whyHeld, mktCapPrice)

    def completed_order(contract, order, orderState):
        if order.account != api.account:
            return
        order_id = order.orderId if order.orderId > 0 and order.clientId == api.clientid else 0
        open_order(order_id, contract, order, orderState, completed=True)

    @wraps(original_exec)
    def execution(reqId, contract, execution):
        if execution.acctNumber != api.account:
            return
        if execution.clientId != api.clientid or execution.orderId <= 0:
            execution = copy(execution)
            execution.orderId = f"external-{execution.permId}"
        original_exec(reqId, contract, execution)

    api.nextValidId = next_id
    api.openOrder = open_order
    api.orderStatus = order_status
    api.execDetails = execution
    api.contractDetails = contract_details
    api.contractDetailsEnd = contract_end
    api.completedOrder = completed_order
    return state
