import math
from types import SimpleNamespace

import pytest
from vnpy.event import EventEngine
from vnpy.trader.constant import Direction, Exchange, Product
from vnpy.trader.object import ContractData
pytest.importorskip("vnpy_binance")
from vnpy_rest import Request  # noqa: E402

from bridge.binance_portfolio import BinancePortfolioGateway, PAPI, PUBLIC  # noqa: E402


@pytest.fixture
def gateway():
    return BinancePortfolioGateway(EventEngine(), "BINANCE_PORTFOLIO_LIVE")


def test_papi_routes_and_public_requests_never_carry_keys(gateway):
    api = gateway.rest_api
    api.key, api.secret = "test-key", b"test-secret"
    private = api.sign(Request("GET", "/papi/v1/account", None, None, None))
    assert api.make_full_url(private.path).startswith(PAPI + "/papi/v1/account?")
    assert private.headers["X-MBX-APIKEY"] == "test-key"
    public = api.sign(Request("GET", "/fapi/v1/exchangeInfo", None, None, None))
    assert api.make_full_url(public.path) == PUBLIC + "/fapi/v1/exchangeInfo"
    assert not public.headers
    for method, path in [
        ("POST", "/papi/v1/um/order"),
        ("PUT", "/papi/v1/um/leverage"),
        ("GET", "/fapi/v3/account"),
    ]:
        with pytest.raises(PermissionError):
            api.add_request(method, path, callback=lambda *args: None)
    with pytest.raises(PermissionError):
        gateway.send_order(None)
    with pytest.raises(PermissionError):
        gateway.cancel_order(None)


def test_equity_units_negative_available_and_missing_available(gateway):
    rows = []
    gateway.on_account = rows.append
    data = dict(
        accountEquity="100",
        actualEquity="120",
        totalAvailableBalance="-5",
        accountInitialMargin="40",
        accountMaintMargin="20",
        accountStatus="NORMAL",
    )
    gateway.rest_api.on_query_account(data, None)
    account = rows[-1]
    assert (account.balance, account.available, account.frozen) == (100, -5, 105)
    assert account.quote_currency == "USD"
    assert account.extra["actual_equity_usd"] == 120
    assert account.extra["scope"] == "whole_portfolio_not_um_only"
    data["totalAvailableBalance"] = ""
    gateway.rest_api.on_query_account(data, None)
    assert math.isnan(rows[-1].available)
    assert rows[-1].extra["available_status"] == "unavailable"


def test_hedged_positions_do_not_collapse_or_disappear(gateway):
    gateway.on_contract(
        ContractData(
            symbol="BTCUSDT_SWAP_BINANCE",
            name="BTCUSDT",
            exchange=Exchange.GLOBAL,
            product=Product.SWAP,
            size=1,
            pricetick=0.1,
            gateway_name=gateway.gateway_name,
        )
    )
    rows = []
    gateway.on_position = rows.append
    base = dict(
        symbol="BTCUSDT", entryPrice="60000", unRealizedProfit="12", markPrice="61000"
    )
    gateway.rest_api.on_query_position(
        [
            dict(base, positionSide="LONG", positionAmt=".1"),
            dict(base, positionSide="SHORT", positionAmt="-.2"),
            dict(base, positionSide="BOTH", positionAmt="-.3"),
        ],
        None,
    )
    assert [(p.direction, p.volume) for p in rows] == [
        (Direction.LONG, 0.1),
        (Direction.SHORT, 0.2),
        (Direction.NET, -0.3),
    ]
    assert len({p.vt_positionid for p in rows}) == 3
    assert rows[1].extra["signed_quantity"] == -0.2
    with pytest.raises(ValueError, match="UNKNOWN_POSITION_CONTRACT"):
        gateway.rest_api.on_query_position(
            [dict(base, symbol="UNKNOWN", positionSide="BOTH", positionAmt="1")], None
        )


def test_poll_queue_dedup_and_timeout(gateway):
    api = gateway.rest_api
    api.query_account()
    api.query_account()
    assert api.queue.qsize() == 1
    calls = []

    def respond(*args, **kwargs):
        calls.append(kwargs["timeout"])
        raise TimeoutError()

    api.on_error = lambda *args: None
    request = api.queue.get_nowait()
    api.process_request(request, SimpleNamespace(request=respond))
    assert calls == [10] and not api.pending
    api.query_account()
    assert api.queue.qsize() == 1


def test_portfolio_native_rpc_snapshot_and_zero_reconciliation(tmp_path):
    from conftest import configuration, wait_for
    from bridge.service import Runtime

    cfg = configuration(tmp_path, native=(2,))
    cfg["gateways"][0].update(kind="binance_portfolio", name="BINANCE_PORTFOLIO_LIVE")
    server = Runtime(cfg)
    try:
        gateway = server.main.gateways["BINANCE_PORTFOLIO_LIVE"]
        gateway.on_contract(
            ContractData(
                symbol="BTCUSDT_SWAP_BINANCE",
                name="BTCUSDT",
                exchange=Exchange.GLOBAL,
                product=Product.SWAP,
                size=1,
                pricetick=0.1,
                gateway_name=gateway.gateway_name,
            )
        )
        data = dict(
            accountEquity="100",
            actualEquity="110",
            totalAvailableBalance="60",
            accountInitialMargin="30",
            accountMaintMargin="10",
            accountStatus="NORMAL",
        )
        gateway.rest_api.on_query_account(data, None)
        row = dict(
            symbol="BTCUSDT",
            positionSide="BOTH",
            positionAmt="-.2",
            entryPrice="60000",
            unRealizedProfit="12",
            markPrice="59000",
        )
        gateway.rest_api.on_query_position([row], None)
        wait_for(lambda: len(server.main.get_all_positions()) == 1)
        snap = server.rpc.get_gateway_snapshot(gateway.gateway_name)
        assert snap["accounts"][0].source_currency == "USD"
        assert snap["accounts"][0].extra["actual_equity_usd"] == 110
        assert snap["positions"][0].volume == -0.2
        gateway.rest_api.on_query_position([], None)
        wait_for(lambda: server.main.get_all_positions()[0].volume == 0)
        assert not server.status.snapshot()[gateway.gateway_name][
            "user_stream_connected"
        ]
    finally:
        server.close()


def armed_gateway(gateway):
    from bridge.safety import Policy

    gateway.policy = Policy(True)
    gateway.trading_enabled = True
    gateway.stream_connected = True
    gateway.hedged = True
    gateway.on_contract(
        ContractData(
            symbol="QQQUSDT_SWAP_BINANCE",
            name="QQQUSDT",
            exchange=Exchange.GLOBAL,
            product=Product.SWAP,
            size=1,
            pricetick=0.01,
            gateway_name=gateway.gateway_name,
        )
    )
    gateway.rules["QQQUSDT"] = dict(
        status="TRADING",
        filters=[
            dict(
                filterType="PRICE_FILTER",
                minPrice=".01",
                maxPrice="20000",
                tickSize=".01",
            ),
            dict(filterType="LOT_SIZE", minQty=".01", maxQty="20000", stepSize=".01"),
            dict(
                filterType="MARKET_LOT_SIZE",
                minQty=".01",
                maxQty="2000",
                stepSize=".01",
            ),
            dict(filterType="MIN_NOTIONAL", notional="5"),
        ],
    )
    return gateway


def request_for(direction=None, offset=None, volume=0.01, price=660):
    from vnpy.trader.constant import Offset, OrderType
    from vnpy.trader.object import OrderRequest

    return OrderRequest(
        symbol="QQQUSDT_SWAP_BINANCE",
        exchange=Exchange.GLOBAL,
        direction=direction or Direction.LONG,
        offset=offset or Offset.OPEN,
        type=OrderType.LIMIT,
        price=price,
        volume=volume,
    )


def test_prepare_post_only_and_reduce_only_without_sending(gateway):
    from vnpy.trader.constant import Offset

    gateway = armed_gateway(gateway)
    gateway.hedged = False
    order = request_for(direction=Direction.SHORT, offset=Offset.CLOSE)
    order.extra = {"post_only": True}
    params = gateway.prepare_order(order)
    assert params["timeInForce"] == "GTX" and params["reduceOnly"] == "true"
    assert gateway.rest_api.queue.empty()
    with pytest.raises(ValueError, match="PRICE_TICK"):
        gateway.prepare_order(request_for(price=660.001))
    with pytest.raises(ValueError, match="QUANTITY_STEP"):
        gateway.prepare_order(request_for(volume=0.011))
    gateway.stream_connected = False
    with pytest.raises(RuntimeError, match="NOT_READY"):
        gateway.prepare_order(order)


def test_hedge_order_cancel_wire_and_durable_intent(gateway, tmp_path):
    from vnpy.trader.constant import Offset
    from vnpy.trader.object import CancelRequest

    gateway = armed_gateway(gateway)
    gateway.journal = tmp_path / "journal.json"
    oid = gateway.send_order(request_for())
    wire = gateway.rest_api.queue.get_nowait()
    assert wire.method == "POST" and wire.path == "/papi/v1/um/order"
    assert wire.params["positionSide"] == "LONG" and "reduceOnly" not in wire.params
    key = oid.split(".", 1)[1]
    import json

    assert json.loads(gateway.journal.read_text())["orders"][key]["status"] == "PENDING"
    assert key in gateway.uncertain
    with pytest.raises(RuntimeError, match="RECOVERY_NOT_READY"):
        gateway.send_order(request_for())
    row = dict(gateway.records["orders"][key], status="NEW", orderId=123, updateTime=1)
    gateway.accept_order(row, "test")
    assert key not in gateway.uncertain
    gateway.cancel_order(
        CancelRequest(
            orderid=key, symbol="QQQUSDT_SWAP_BINANCE", exchange=Exchange.GLOBAL
        )
    )
    cancel = gateway.rest_api.queue.get_nowait()
    assert (
        cancel.method == "DELETE"
        and cancel.params["origClientOrderId"] == row["clientOrderId"]
    )
    assert gateway.records["orders"][key]["status"] == "NEW"
    wire = gateway.send_order(
        request_for(direction=Direction.SHORT, offset=Offset.CLOSE)
    )
    close = gateway.rest_api.queue.get_nowait()
    assert close.params["side"] == "SELL" and close.params["positionSide"] == "LONG"


def test_native_price_and_quantity_rules_and_account_mutations(gateway):
    gateway = armed_gateway(gateway)
    for kwargs in [
        dict(volume=0.005),
        dict(volume=20001),
        dict(price=660.001),
        dict(price=20001),
    ]:
        with pytest.raises((ValueError, PermissionError)):
            gateway.send_order(request_for(**kwargs))
    assert gateway.prepare_order(request_for(volume=0.02, price=1200))["quantity"] == "0.02"
    for method, path in [
        ("POST", "/papi/v1/um/leverage"),
        ("POST", "/papi/v1/um/positionSide/dual"),
        ("DELETE", "/papi/v1/um/allOpenOrders"),
    ]:
        with pytest.raises(PermissionError):
            gateway.rest_api.add_request(method, path)
    gateway.trading_enabled = False
    with pytest.raises(PermissionError):
        gateway.send_order(request_for())


def test_ws_trade_dedup_terminal_monotonicity_and_market_filter(gateway):
    gateway = armed_gateway(gateway)
    orders = []
    trades = []
    gateway.on_order = orders.append
    gateway.on_trade = trades.append
    packet = {
        "e": "ORDER_TRADE_UPDATE",
        "fs": "UM",
        "E": 1000,
        "o": dict(
            s="QQQUSDT",
            c="abc",
            i=123,
            S="BUY",
            ps="LONG",
            o="LIMIT",
            f="GTC",
            p="660",
            q=".01",
            z=".01",
            X="FILLED",
            T=1000,
            x="TRADE",
            l=".01",
            t=7,
            L="660",
            n=".0033",
            N="USDT",
            rp="0",
        ),
    }
    gateway.user_api.on_packet(packet)
    gateway.user_api.on_packet(packet)
    assert len(trades) == 1 and trades[0].tradeid == "QQQUSDT:7"
    assert (
        trades[0].orderid == "QQQUSDT:abc" and trades[0].extra["commission"] == ".0033"
    )
    gateway.accept_order(
        dict(
            gateway.records["orders"]["QQQUSDT:abc"],
            status="NEW",
            executedQty="0",
            updateTime=2000,
        ),
        "late_rest",
    )
    assert gateway.records["orders"]["QQQUSDT:abc"]["status"] == "FILLED"
    packet["fs"] = "CM"
    gateway.user_api.on_packet(packet)
    assert len(trades) == 1
    # Simulated REST duplicate shares precisely the same symbol/trade identity.
    gateway.accept_trade(
        dict(
            symbol="QQQUSDT",
            clientOrderId="abc",
            orderId=123,
            id=7,
            side="BUY",
            positionSide="LONG",
            price="660",
            qty=".01",
            time=1000,
        ),
        "rest",
    )
    assert len(trades) == 1


def test_timeout_keeps_unknown_order_and_never_resends(gateway):
    gateway = armed_gateway(gateway)
    oid = gateway.send_order(request_for())
    key = oid.split(".", 1)[1]
    request = gateway.rest_api.queue.get_nowait()
    gateway.rest_api.mutation_error(TimeoutError, TimeoutError(), None, request)
    queued = gateway.rest_api.queue.get_nowait()
    assert queued.method == "GET" and queued.path == "/papi/v1/um/order"
    assert key in gateway.uncertain
    assert gateway.records["orders"][key]["status"] == "PENDING"
    with pytest.raises(RuntimeError):
        gateway.send_order(request_for())


def test_recovery_replays_native_records_and_pages_trades(gateway):
    gateway = armed_gateway(gateway)
    row = dict(
        symbol="QQQUSDT",
        clientOrderId="recovered",
        orderId=55,
        status="NEW",
        side="BUY",
        positionSide="LONG",
        type="LIMIT",
        timeInForce="GTC",
        price="650",
        origQty=".01",
        executedQty="0",
        time=1000,
    )
    gateway.records["orders"]["QQQUSDT:recovered"] = row
    orders = []
    gateway.on_order = orders.append
    gateway.recover()
    assert orders[0].orderid == "QQQUSDT:recovered"
    assert not gateway.uncertain
    requests = list(gateway.rest_api.queue.queue)
    assert all(r.method == "GET" for r in requests)
    assert any(r.path == "/papi/v1/um/userTrades" for r in requests)


def test_papi_policy_write_allowlist():
    from bridge.safety import Policy, TradingDisabled

    for method in ["POST", "DELETE"]:
        with pytest.raises(TradingDisabled):
            Policy(False).rest(method, "/papi/v1/um/order")
        Policy(True).rest(method, "/papi/v1/um/order")
    with pytest.raises(TradingDisabled):
        Policy(True).rest("PUT", "/papi/v1/um/order")
    with pytest.raises(TradingDisabled):
        Policy(True).rest("POST", "/papi/v1/um/leverage")


def test_oneway_close_and_hedge_ambiguous_offset(gateway):
    from vnpy.trader.constant import Offset

    gateway = armed_gateway(gateway)
    gateway.hedged = False
    gateway.send_order(request_for(offset=Offset.CLOSE))
    wire = gateway.rest_api.queue.get_nowait()
    assert wire.params["positionSide"] == "BOTH" and wire.params["reduceOnly"] == "true"
    gateway.uncertain.clear()
    gateway.hedged = True
    req = request_for()
    req.offset = Offset.NONE
    with pytest.raises(ValueError, match="HEDGE_MODE"):
        gateway.send_order(req)


def test_trade_recovery_paginates_and_persists_cursor(gateway):
    gateway = armed_gateway(gateway)
    gateway.accept_trade = lambda *args: None
    rows = [dict(id=i) for i in range(1000)]
    gateway.rest_api.on_trades(rows, SimpleNamespace(extra={"symbol": "QQQUSDT"}))
    request = gateway.rest_api.queue.get_nowait()
    assert request.params["fromId"] == 1000
    assert gateway.records["cursors"]["QQQUSDT"] == 999
    gateway.rest_api.on_trades([], SimpleNamespace(extra={"symbol": "QQQUSDT"}))
    assert "QQQUSDT" in gateway.trade_sync


def test_native_binance_subscriptions_deduplicate_and_restore(gateway):
    from vnpy.trader.object import SubscribeRequest

    gateway = armed_gateway(gateway)
    market = gateway.md_api
    market.kline_stream = False
    packets = []
    market.send_subscribe_packet = lambda api, channels: packets.append((api, list(channels))) if channels else None
    req = SubscribeRequest("QQQUSDT_SWAP_BINANCE", Exchange.GLOBAL)
    gateway.subscribe(req)
    gateway.subscribe(req)
    market.subscribe_new_channels()
    assert len(packets) == 2
    assert all(len(channels) == len(set(channels)) for _, channels in packets)
    baseline = dict(packets)
    packets.clear()
    market.on_connected()
    market.public_api.on_connected()
    assert dict(packets) == baseline


def test_portfolio_cold_depth_and_resubscribe_without_a_ticker(gateway):
    from datetime import datetime, timezone

    from vnpy.trader.object import SubscribeRequest

    from bridge.gateways import add_binance_market_unsubscribe

    gateway = armed_gateway(gateway)
    market = gateway.md_api
    market.kline_stream = False
    packets, ticks = [], []
    gateway.on_tick = ticks.append
    for connection in (market, market.public_api):
        connection.wsapp = SimpleNamespace(sock=SimpleNamespace(connected=True))
        connection.send_packet = packets.append
    add_binance_market_unsubscribe(gateway)
    req = SubscribeRequest("QQQUSDT_SWAP_BINANCE", Exchange.GLOBAL)
    event_time = 1790000000000
    packet = {"stream": "qqqusdt@depth10", "data": {"E": event_time, "b": [["20", "1"]], "a": [["21", "2"]]}}
    for cycle in range(2):
        gateway.subscribe(req)
        gateway.subscribe(req)
        market.subscribe_new_channels()
        assert [p["method"] for p in packets] == ["SUBSCRIBE", "SUBSCRIBE"]
        market.public_api.on_packet(packet)
        tick = ticks[-1]
        assert len(ticks) == cycle + 1 and tick.last_price == 0
        assert (tick.bid_price_1, tick.ask_price_1) == (20, 21)
        assert tick.datetime == datetime.fromtimestamp(event_time / 1000, timezone.utc)
        assert tick._market_quote_source == "depth10"
        gateway.unsubscribe(req)
        market.public_api.on_packet(packet)
        assert len(ticks) == cycle + 1
        assert [p["method"] for p in packets[-2:]] == ["UNSUBSCRIBE", "UNSUBSCRIBE"]
        packets.clear()


def test_trade_history_explicit_track_empty_failure_and_server_id(gateway):
    gateway = armed_gateway(gateway)
    emitted = []
    gateway.on_trade = emitted.append
    contract = gateway.get_contract_by_name("QQQUSDT")
    assert gateway.trade_history_status() == ({}, [])
    gateway.track_trade_history(contract)
    gateway.track_trade_history(contract)
    queued = gateway.rest_api.queue.get_nowait()
    assert gateway.rest_api.queue.empty()
    assert queued.params["endTime"] - queued.params["startTime"] == 24 * 60 * 60 * 1000
    assert gateway.trade_history_status()[0][contract.vt_symbol]["sync_in_progress"]
    queued.on_failed(429, queued)
    assert gateway.trade_history_status()[0][contract.vt_symbol]["state"] == "failed"
    gateway.rest_api.pending.clear()
    gateway.rest_api.query_trades(contract.name)
    queued = gateway.rest_api.queue.get_nowait()
    gateway.rest_api.on_trades([], queued)
    assert gateway.trade_history_status()[0][contract.vt_symbol]["state"] == "synchronized_empty"
    row = dict(
        symbol="QQQUSDT", id=99, orderId=902, price="500", qty=".05",
        side="BUY", positionSide="BOTH", time=1770000000000,
    )
    gateway.accept_trade(row, "rest_recovery")
    gateway.accept_trade(dict(row, clientOrderId="other"), "private_ws")
    assert len(emitted) == 1 and emitted[0].tradeid == "QQQUSDT:99"
    assert emitted[0].orderid == "QQQUSDT:exchange:902"
    assert emitted[0].extra["order_reference"] == "exchange_order_id"
    assert gateway.trade_history_status()[0][contract.vt_symbol]["available_count"] == 1
