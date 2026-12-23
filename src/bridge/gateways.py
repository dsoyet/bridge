"""Native gateways with instance-level safety and completion observations."""

import inspect
import time
from threading import RLock, local
from functools import wraps
from copy import copy
from datetime import datetime, timezone
from importlib import import_module
from math import isfinite
from tzlocal import get_localzone

from .safety import protect
from .snapshots import snapshot_record
from .time_semantics import utc_time


def ib_has_quote(tick):
    """Reject IB's unavailable price/size pairs before they enter the OMS."""
    return any(
        isfinite(price) and (price not in (-1, 0) or size > 0)
        for price, size in (
            (tick.bid_price_1, tick.bid_volume_1),
            (tick.ask_price_1, tick.ask_volume_1),
            (tick.last_price, tick.last_volume),
        )
    )


def gateway_class(kind):
    module, name, extra = {
        "ctp": ("vnpy_ctp", "CtpGateway", "ctp"),
        "ib": ("vnpy_ib", "IbGateway", "ib"),
        "binance_spot": ("vnpy_binance", "BinanceSpotGateway", "binance"),
        "binance_portfolio": ("vnpy_binance", "BinancePortfolioGateway", "binance"),
        "mock": (".mock", "MockGateway", None),
        "qmt": (".qmt", "QmtGateway", None),
    }[kind]
    try:
        return getattr(import_module(module, __package__), name)
    except ModuleNotFoundError as exc:
        if extra is None or exc.name != f"vnpy_{extra}":
            raise
        raise RuntimeError(f"Gateway {kind} requires uv sync --locked --extra {extra}") from exc


def after(obj, method, callback):
    original = getattr(obj, method)
    signature = inspect.signature(original)

    @wraps(original)
    def observed(*args, **kwargs):
        bound = signature.bind(*args, **kwargs).arguments
        result = original(*args, **kwargs)
        callback(dict(bound))
        return result

    setattr(obj, method, observed)


def before(obj, method, callback):
    original = getattr(obj, method)
    signature = inspect.signature(original)

    @wraps(original)
    def observed(*args, **kwargs):
        if callback(dict(signature.bind(*args, **kwargs).arguments)) is False:
            return None
        return original(*args, **kwargs)

    setattr(obj, method, observed)


def retry_ctp_authentication(gateway, update):
    """Retry explicit front-not-ready replies on the current trading connection."""
    from vnpy.event import EVENT_TIMER

    api = gateway.td_api
    engine = gateway.event_engine
    lock = RLock()
    delays = (15, 60)
    online = False
    attempts = 0
    retry_at = None

    def front(connected):
        nonlocal online, retry_at, attempts
        with lock:
            online = connected
            retry_at = None
            attempts = 0

    before(api, "onFrontConnected", lambda _: front(True))
    before(api, "onFrontDisconnected", lambda _: front(False))

    def response(parameters):
        nonlocal retry_at
        if not parameters["last"]:
            return
        error = int((parameters["error"] or {}).get("ErrorID", 0))
        with lock:
            if not online:
                return
            if not error:
                retry_at = None
                update(ctp_auth_error_id=None, error_code=None)
            elif error in (7, 8) and attempts < len(delays):
                if retry_at is None:
                    retry_at = time.monotonic() + delays[attempts]
                update(state="NETWORK_CONNECTED", authenticated=False,
                       error_code="CTP_AUTH_FRONT_NOT_READY", ctp_auth_error_id=error)
            else:
                retry_at = None
                update(state="AUTHENTICATION_FAILED", authenticated=False,
                       error_code="CTP_AUTH_REJECTED", ctp_auth_error_id=error)

    after(api, "onRspAuthenticate", response)

    def retry(_):
        nonlocal retry_at, attempts
        with lock:
            if not online or retry_at is None or time.monotonic() < retry_at:
                return
            retry_at = None
            attempts += 1
            gateway.write_log(f"CTP trading front authentication retry {attempts}/{len(delays)}")
            api.authenticate()

    engine.register(EVENT_TIMER, retry)
    original_close = gateway.close

    @wraps(original_close)
    def close():
        front(False)
        engine.unregister(EVENT_TIMER, retry)
        return original_close()

    gateway.close = close


def instrument(gateway, kind, status, policy, collision_check, position_complete, *,
               snapshots):
    name = gateway.gateway_name
    binance_local_zone = get_localzone() if kind.startswith("binance") else None

    def update(**values):
        status.update(name, **values)

    def disconnect(*_):
        status.disconnected(name)

    protect(gateway, policy)
    if kind == "qmt":
        gateway.observe_state = update
        gateway.claim_contract = collision_check
        gateway.complete_positions = lambda seen: position_complete(name, seen)
        gateway.snapshots = snapshots
    log = gateway.write_log
    # Vendor diagnostics may contain raw packets, response bodies or authenticated URLs.
    gateway.write_log = (lambda message: None) if kind.startswith("binance") else lambda message: log(policy.redact(message))
    collector = local()
    capture_tables = {"on_account": ("accounts", "vt_accountid"),
                      "on_position": ("positions", "vt_positionid")}
    ib_batches = {}

    def observe(method, data):
        table, identity = capture_tables[method]
        row = snapshot_record(data, table)
        bucket = getattr(collector, "snapshot_rows", None)
        if bucket is not None and table in bucket:
            bucket[table][row[identity]] = row
        elif kind == "ib" and table in ib_batches:
            rows = ib_batches[table][1]
            if rows is not None:
                rows[row[identity]] = row
        elif kind in {"ib", "binance_spot"}:
            snapshots.delta(name, table, row)

    def finish(table, token, rows, trading_day=None):
        selected = [row for row in rows.values()
                    if table != "positions" or float(row.get("volume") or 0)]
        if snapshots.complete(name, table, token, selected, trading_day):
            return True
        snapshots.fail(name, table, token)
        return False
    for event_method in (
        "on_account",
        "on_position",
        "on_order",
        "on_trade",
        "on_contract",
        "on_tick",
    ):
        native = getattr(gateway, event_method)

        def provenance(data, native=native, event_method=event_method):
            data = copy(data)
            data.source_market = kind
            data.source_account = getattr(gateway, "source_account", None)
            if event_method == "on_tick" and binance_local_zone is not None:
                data._rpc_localtime_utc = utc_time(
                    data.localtime, binance_local_zone, observed_at=datetime.now(timezone.utc)
                )
            if kind.startswith("binance") and hasattr(data, "accountid"):
                data.source_currency = getattr(data, "quote_currency", data.accountid)
            elif kind == "qmt":
                data.source_currency = getattr(data, "source_currency", None)
            elif kind == "ib" and hasattr(data, "accountid"):
                data.source_currency = data.accountid.rsplit(".", 1)[-1]
            elif event_method == "on_account":
                data.source_currency = getattr(collector, "currency", None)
            else:
                data.source_currency = None
            if event_method in capture_tables:
                observe(event_method, data)
            native(data)

        setattr(gateway, event_method, provenance)
    original_position = gateway.on_position

    def on_position(position):
        if getattr(collector, "seen", None) is not None:
            collector.seen.add(position.vt_positionid)
        original_position(position)

    gateway.on_position = on_position

    def full_position_query(obj, method, ctp=False):
        original = getattr(obj, method)

        @wraps(original)
        def receive(*args, **kwargs):
            parameters = inspect.signature(original).bind(*args, **kwargs).arguments
            collector.seen = set()
            try:
                # Upstream CTP returns early on an empty final callback. Flush its
                # native accumulated positions before observing the query end.
                if (
                    ctp
                    and parameters.get("last")
                    and not parameters.get("data")
                    and not parameters.get("error", {}).get("ErrorID")
                ):
                    for position in obj.positions.values():
                        gateway.on_position(position)
                    obj.positions.clear()
                result = original(*args, **kwargs)
                if (not ctp or parameters.get("last")) and not parameters.get(
                    "error", {}
                ).get("ErrorID"):
                    position_complete(name, collector.seen)
                return result
            finally:
                collector.seen = None

        setattr(obj, method, receive)

    for method, flag in [("on_contract", "contracts_seen"), ("on_tick", "last_tick")]:
        original = getattr(gateway, method)

        def emit(data, method=method, flag=flag, original=original):
            if kind == "ib" and method == "on_contract" and data.gateway_name == "IB":
                # Official IbApi.save_contract_data hardcodes cached contracts
                # to "IB". Restore this instance's configured name on emission,
                # without modifying the vendor cache or its implementation.
                data = copy(data)
                data.native_cached_gateway_name = data.gateway_name
                data.gateway_name = name
            if not collision_check(data):
                return
            update(
                **{
                    flag: datetime.now(timezone.utc).isoformat()
                    if flag == "last_tick"
                    else True
                }
            )
            original(data)

        setattr(gateway, method, emit)
    if kind == "ctp":
        from vnpy_ctp.gateway.ctp_gateway import symbol_contract_map

        from .commission import CommissionQuery

        gateway.commission = CommissionQuery(gateway.td_api)
        trading_day = None
        before(
            gateway.td_api,
            "onRspQryTradingAccount",
            lambda p: setattr(
                collector, "currency", p.get("data", {}).get("CurrencyID")
            ),
        )
        for source, api in [("td", gateway.td_api), ("md", gateway.md_api)]:
            after(api, "onFrontConnected", lambda p: update(network=True))
            after(api, "onFrontDisconnected", disconnect)

            def login(p, source=source):
                nonlocal trading_day
                if p["error"].get("ErrorID"):
                    update(
                        state="AUTHENTICATION_FAILED", error_code="CTP_LOGIN_REJECTED"
                    )
                elif source == "td":
                    parsed = (p.get("data") or {}).get("TradingDay")
                    trading_day = parsed if isinstance(parsed, str) and len(parsed) == 8 and parsed.isascii() and parsed.isdecimal() else None
                    gateway.trading_day=trading_day
                    update(authenticated=True, network=True)
                else:
                    update(
                        market_data_connected=True,
                        authenticated=gateway.td_api.login_status,
                    )

            after(api, "onRspUserLogin", login)

        def completed(flag):
            def receive(p):
                if p.get("error", {}).get("ErrorID"):
                    update(error_code="CTP_QUERY_REJECTED")
                elif p.get("last"):
                    update(**{flag: True})

            return receive

        after(
            gateway.td_api, "onRspQryTradingAccount", completed("account_initialized")
        )
        after(
            gateway.td_api,
            "onRspQryInvestorPosition",
            completed("positions_initialized"),
        )
        full_position_query(gateway.td_api, "onRspQryInvestorPosition", ctp=True)

        def capture_ctp(table, request_name, callback_name):
            api = gateway.td_api
            request = getattr(api, request_name)
            callback = getattr(api, callback_name)
            signature = inspect.signature(callback)
            batch = None

            def issue(payload, reqid):
                nonlocal batch
                if table == "positions" and batch:
                    api.positions.clear()
                token = snapshots.begin(name, table)
                batch = (reqid, token, {})
                result = request(payload, reqid)
                if result != 0 and batch and batch[0] == reqid:
                    snapshots.fail(name, table, token)
                    batch = (reqid, token, None)
                return result

            @wraps(callback)
            def receive(*args, **kwargs):
                nonlocal batch
                p = signature.bind(*args, **kwargs).arguments
                if batch is None:
                    return callback(*args, **kwargs)
                reqid, token, rows = batch
                if p["reqid"] != reqid or not snapshots.is_current(name, table, token) or rows is None:
                    return None
                data = p.get("data") or {}
                incomplete = table == "positions" and data and (
                    "Position" not in data
                    or data["Position"] and data.get("InstrumentID") not in symbol_contract_map
                )
                if (p.get("error") or {}).get("ErrorID") or incomplete:
                    if table == "positions":
                        api.positions.clear()
                    snapshots.fail(name, table, token)
                    batch = (reqid, token, None)
                    return None
                collector.snapshot_rows = {table: rows}
                try:
                    result = callback(*args, **kwargs)
                finally:
                    collector.snapshot_rows = None
                if p["last"]:
                    finish(table, token, rows, trading_day)
                    batch = (reqid, token, None)
                return result

            setattr(api, request_name, issue)
            setattr(api, callback_name, receive)

        capture_ctp("accounts", "reqQryTradingAccount", "onRspQryTradingAccount")
        capture_ctp("positions", "reqQryInvestorPosition", "onRspQryInvestorPosition")
        retry_ctp_authentication(gateway, update)
    elif kind == "ib":
        api = gateway.api
        from vnpy.event import EVENT_TIMER

        from .ib_orders import instrument_ib_orders

        ib_orders = instrument_ib_orders(gateway, snapshots.path)
        before(gateway, "on_tick", lambda p: ib_has_quote(p["data"]))

        def unsubscribe(req):
            api.unsubscribe(req)
            # A subsequent subscription must cancel the new request ID.
            for reqid, tick in tuple(api.ticks.items()):
                if tick.vt_symbol == req.vt_symbol:
                    api.ticks.pop(reqid, None)

        gateway.unsubscribe = unsubscribe
        for method in ("updateAccountValue", "updatePortfolio", "accountDownloadEnd"):
            before(api, method, lambda p: p.get("accountName") == api.account)
        before(
            api,
            "updateAccountValue",
            lambda p: setattr(collector, "currency", p.get("currency")),
        )
        before(
            api,
            "openOrder",
            lambda p: getattr(p.get("ib_order"), "account", None) == api.account,
        )
        before(
            api,
            "execDetails",
            lambda p: getattr(p.get("execution"), "acctNumber", None) == api.account,
        )
        after(api, "connectAck", lambda p: update(network=True))
        initialized = False
        transport_healthy = False
        next_refresh = 0.0
        next_account_refresh = 0.0
        account_batch_ready = True
        exec_request_id = None
        account_lock = RLock()

        def begin_ib(*, keep_confirmed=False):
            nonlocal next_account_refresh, account_batch_ready
            next_account_refresh = time.monotonic() + 120
            account_batch_ready = True
            api.accounts.clear()
            ib_batches.clear()
            ib_batches.update({
                table: (None if keep_confirmed else snapshots.begin(name, table), {})
                for table in ("accounts", "positions")
            })

        def refresh_account_download(*, keep_confirmed=False):
            # IB only streams changed values after the initial full download.
            with account_lock:
                api.client.reqAccountUpdates(False, api.account)
                begin_ib(keep_confirmed=keep_confirmed)
                api.client.reqAccountUpdates(True, api.account)

        def request_execution_state():
            nonlocal exec_request_id, next_refresh
            from ibapi.execution import ExecutionFilter

            next_refresh = time.monotonic() + 30
            if ib_orders.begin_open_orders():
                api.client.reqAllOpenOrders()
            api.reqid += 1
            exec_request_id = api.reqid
            filt = ExecutionFilter()
            filt.acctCode = api.account
            api.client.reqExecutions(exec_request_id, filt)
            api.client.reqCompletedOrders(False)

        def sync_ib():
            begin_ib()
            api.client.reqPositions()
            request_execution_state()

        def authenticated(p):
            nonlocal initialized, transport_healthy
            if initialized:
                return
            initialized = True
            transport_healthy = True
            update(authenticated=True, network=True, error_code=None)
            sync_ib()

        def socket_closed(p):
            nonlocal initialized, transport_healthy
            initialized = False
            transport_healthy = False
            ib_batches.clear()
            ib_orders.reset_open_orders()
            disconnect()

        def refresh_native_state(_event):
            if not transport_healthy or not api.status or not api.account:
                return
            now = time.monotonic()
            if now >= next_account_refresh:
                refresh_account_download(keep_confirmed=True)
            if now >= next_refresh:
                request_execution_state()

        after(api, "connectionClosed", socket_closed)
        gateway.event_engine.register(EVENT_TIMER, refresh_native_state)
        after(api, "nextValidId", authenticated)
        after(api, "openOrderEnd", lambda p: update(orders_initialized=True))

        after(api, "openOrderEnd", lambda p: ib_orders.finish_open_orders())
        after(api, "completedOrdersEnd", lambda p: update(historical_orders_initialized=True))
        after(api, "execDetailsEnd", lambda p: (
            update(trades_initialized=True) if p.get("reqId") == exec_request_id else None
        ))

        def observe_account_ready(p):
            nonlocal account_batch_ready
            if p["accountName"] == api.account and p["key"] == "accountReady" and p["val"].lower() == "false":
                account_batch_ready = False
                for table in ("accounts", "positions"):
                    batch = ib_batches.get(table)
                    if batch is None or batch[0] is None:
                        token = snapshots.begin(name, table)
                        snapshots.fail(name, table, token)
                        if batch is not None:
                            ib_batches[table] = (token, None)

        after(api, "updateAccountValue", observe_account_ready)

        def finish_ib(p):
            if not transport_healthy or p.get("accountName") != api.account or not ib_batches:
                return
            complete = account_batch_ready and bool(api.accounts)
            if complete:
                api.updateAccountTime("")
            for table, (token, rows) in tuple(ib_batches.items()):
                # Keep the previous confirmed view readable while a periodic download is in flight.
                if token is None:
                    token = snapshots.begin(name, table)
                if not complete or rows is None:
                    snapshots.fail(name, table, token)
                elif finish(table, token, rows):
                    update(**{("account" if table == "accounts" else table) + "_initialized": True})
            ib_batches.clear()

        after(api, "accountDownloadEnd", finish_ib)

        def observe_portfolio(p):
            if p.get("accountName") != api.account or not p.get("position"):
                return
            contract = p["contract"]
            from vnpy_ib.ib_gateway import EXCHANGE_IB2VT

            exchange = contract.exchange or contract.primaryExchange
            if exchange and exchange not in EXCHANGE_IB2VT:
                position_batch = ib_batches.get("positions")
                token = position_batch[0] if position_batch else None
                token = token or snapshots.begin(name, "positions")
                snapshots.fail(name, "positions", token)
                if position_batch:
                    ib_batches["positions"] = (token, None)

        after(api, "updatePortfolio", observe_portfolio)

        def ib_error(p):
            nonlocal initialized, transport_healthy
            code = p.get("errorCode")
            if code in (502, 504, 1100, 1300):
                transport_healthy = False
                if code != 1100:
                    initialized = False
                ib_batches.clear()
                ib_orders.reset_open_orders()
                disconnect()
                update(state="WAITING_MANUAL", error_code=f"IB_{code}")
            elif code == 1101 or code == 1102 and not transport_healthy:
                transport_healthy = True
                initialized = True
                # Recovery is not proof that prior snapshots are still current.
                status.connecting(name)
                update(network=True, authenticated=True)
                refresh_account_download()
                api.client.reqPositions()
                request_execution_state()
                if code == 1101:
                    previous_subscriptions = tuple(api.subscribed.values())
                    api.subscribed.clear()
                    for request in previous_subscriptions:
                        api.subscribe(request)
            elif code == 2104:
                update(market_data_connected=True)

        after(api, "error", ib_error)

        def serialize_account_callback(callback):
            @wraps(callback)
            def run(*args, **kwargs):
                with account_lock:
                    return callback(*args, **kwargs)
            return run

        for method in ("nextValidId", "connectionClosed", "error", "updateAccountValue",
                       "updateAccountTime", "updatePortfolio", "accountDownloadEnd"):
            setattr(api, method, serialize_account_callback(getattr(api, method)))
    elif kind.startswith("binance"):
        def begin_snapshot(*tables):
            tokens = {table: snapshots.begin(name, table) for table in tables}
            rows = {table: {} for table in tables}

            def publish(emit):
                if not all(snapshots.is_current(name, t, token) for t, token in tokens.items()):
                    return False
                collector.snapshot_rows = rows
                try:
                    emit()
                finally:
                    collector.snapshot_rows = None
                update(network=True, authenticated=True)
                for table, token in tokens.items():
                    if table != "orders" and not finish(table, token, rows[table]):
                        return False
                if "positions" in rows:
                    position_complete(name, set(rows["positions"]))
                return True
            return publish

        gateway.begin_snapshot = begin_snapshot
        gateway.observe_state = update
        if kind == "binance_portfolio":
            from .portfolio import Journal
            gateway.enable_reconciliation(Journal(name))
        else:
            gateway.managed = True
            gateway.on_connection_lost = lambda **flags: status.disconnected(name, **flags)
