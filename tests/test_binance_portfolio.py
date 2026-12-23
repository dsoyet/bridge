from time import monotonic
from types import SimpleNamespace
import pytest

from conftest import Runtime, configuration, wait_for
from bridge.orders import Orders
from bridge.config import validate
from vnpy.trader.constant import Exchange

PM = "BINANCE_PM_LIVE"
SPOT = "BINANCE_SPOT_LIVE"


@pytest.fixture
def gateway(tmp_path):
    pytest.importorskip("vnpy_binance")
    cfg = configuration(tmp_path, native=(1, 2))
    cfg["gateways"] = [
        dict(
            name="BINANCE_LIVE",
            kind="binance",
            enabled=True,
            auto_connect=True,
            setting=dict(api_key="example", api_secret="secret"),
        )
    ]
    runtime = Runtime(validate(cfg, tmp_path / "server.toml"))
    try:
        pm, spot = (runtime.main.gateways[k] for k in (PM, SPOT))
        data = dict(
            symbol="QQQUSDT",
            status="TRADING",
            isSpotTradingAllowed=True,
            quoteAsset="USDT",
            filters=[
                dict(filterType="PRICE_FILTER", minPrice="1", maxPrice="100", tickSize="0.1"),
                dict(filterType="LOT_SIZE", minQty="1", maxQty="100", stepSize="1"),
            ],
        )
        pm.rest_api.on_query_um_contract({"symbols": [dict(data, contractType="PERPETUAL")]})
        pm.rest_api.on_query_cm_contract(
            {"symbols": [dict(data, symbol="QQQUSD_PERP", contractType="PERPETUAL")]}
        )
        pm.rest_api.on_query_margin_contract({"symbols": [data]})
        spot.rest_api.on_query_contract({"symbols": [data]}, None)
        yield runtime
    finally:
        runtime.close()


def test_wallet(gateway, monkeypatch):
    from vnpy_binance import BinancePortfolioGateway, BinanceSpotGateway

    assert type(gateway.main.gateways[PM]) is BinancePortfolioGateway
    assert type(gateway.main.gateways[SPOT]) is BinanceSpotGateway
    rest = gateway.main.gateways[SPOT].rest_api
    query = gateway.rpc.get_wallet_balances
    assert query("BINANCE_LIVE")["total"] is None
    rows = [
        dict(walletName="Earn", activate=True, balance="0.1"),
        dict(walletName="Spot", activate=True, balance="0.2"),
        dict(walletName="Futures", activate=False, balance="0"),
    ]

    def get(method, path, params, data, callback, **kwargs):
        assert (method, path, params, data) == (
            "GET",
            "/sapi/v1/asset/wallet/balance",
            {"quoteAsset": "USDT"},
            {"signed": True},
        )
        callback(rows, None)

    monkeypatch.setattr(rest, "add_request", get)
    monkeypatch.setattr(rest, "active", True)
    from bridge import Client

    with Client("test", {"clients": {"test": gateway.cfg["rpc"]}}) as client:
        result = client.get_wallet_balances("BINANCE_LIVE")
    assert result["ok"] and result["total"] == "0.3" and not result["wallets"][2]["enabled"]

    def timeout(*args, **kwargs):
        raise TimeoutError("sensitive upstream error")

    monkeypatch.setattr(rest, "add_request", timeout)
    error = query(SPOT)
    assert error["total"] is None and not error["ok"] and "sensitive" not in str(error)
    monkeypatch.setattr(rest, "add_request", get)
    rows[0]["balance"] = "NaN"
    assert not query(SPOT)["ok"] and query(SPOT)["total"] is None


def test_native_routing_and_recovery(gateway, monkeypatch, tmp_path):
    pm, spot = (gateway.main.gateways[k] for k in (PM, SPOT))
    gateway.policy.allow_trading = True
    for name in (PM, SPOT):
        gateway.status.update(
            name,
            network=True,
            authenticated=True,
            user_stream_connected=True,
            market_data_connected=True,
            account_initialized=True,
            positions_initialized=True,
            orders_initialized=True,
        )
    monkeypatch.setattr(
        gateway.snapshots,
        "view",
        lambda *_: dict(state="live", items=[dict(accountid="PORTFOLIO_USD", available=100)]),
    )
    pm.portfolio.hedged = False
    pm.portfolio.mode_at = monotonic()
    pm.portfolio.account_normal = True
    pm.portfolio.journal.path = tmp_path / "portfolio.json"
    spot.spot_orders.account(dict(canTrade=True, balances=[dict(asset="USDT", free="100")]))
    packets = []
    spot.trade_api.send_packet = packets.append
    orders = Orders(gateway)
    payload = dict(
        account="PORTFOLIO_USD",
        vt_symbol="QQQUSDT_SWAP_BINANCE.GLOBAL",
        direction="LONG",
        offset="NONE",
        order_type="LIMIT",
        price="2.1",
        volume="2",
        time_in_force="GTC",
        post_only=False,
        reduce_only=False,
    )
    with pytest.raises(PermissionError, match="ACCOUNT_MISMATCH"):
        orders.route("send_order", "ab" * 16, SPOT, payload)
    margin = dict(payload, vt_symbol="QQQUSDT_SPOT_BINANCE.GLOBAL")
    with pytest.raises(ValueError, match="MARKET_READ_ONLY"):
        orders.route("send_order", "ac" * 16, PM, margin)
    with pytest.raises(ValueError, match="MARKET_READ_ONLY"):
        orders.route("send_order", "ad" * 16, PM, dict(payload, vt_symbol="QQQUSD_SWAP_BINANCE.GLOBAL"))
    for _ in range(2):
        result = orders.route("send_order", "aa" * 16, PM, payload)
    req = pm.rest_api.queue.get_nowait()
    assert req.path == "/papi/v1/um/order" and req.method == "POST"
    assert pm.rest_api.queue.empty() and not packets
    key = result["order_key"]
    assert key == "QQQUSDT:" + req.params["newClientOrderId"]
    row = dict(pm.portfolio.records["orders"][key], status="NEW", orderId=99)
    req.callback(row, req)
    wait_for(lambda: gateway.main.get_order(result["vt_orderid"]) is not None)
    cancel = dict(account="PORTFOLIO_USD", vt_orderid=result["vt_orderid"])
    for _ in range(2):
        orders.route("cancel_order", "bb" * 16, PM, cancel)
    delete = pm.rest_api.queue.get_nowait()
    assert delete.method == "DELETE" and delete.params["origClientOrderId"] == row["clientOrderId"]
    delete.callback(dict(row, status="CANCELED"), delete)
    assert orders.operation("aa" * 16, PM, payload["account"])["state"] == "CANCELLED"
    for _ in range(2):
        result = orders.route("send_order", "cc" * 16, SPOT, dict(margin, account="SPOT_PRIMARY"))
    assert [p["method"] for p in packets] == ["order.place"]
    assert pm.rest_api.queue.empty()
    assert packets[0]["params"]["newClientOrderId"] == result["vt_orderid"].split(".")[1]
    client = result["vt_orderid"].split(".")[1]
    spot.trade_api.on_packet(
        dict(
            event=dict(
                e="executionReport",
                s="QQQUSDT",
                c=client,
                C="",
                X="NEW",
                i=55,
                o="LIMIT",
                f="GTC",
                S="BUY",
                p="2.1",
                q="2",
                z="0",
                E=1000,
                l="0",
            )
        )
    )
    wait_for(lambda: gateway.main.get_order(result["vt_orderid"]) is not None)
    for _ in range(2):
        orders.route(
            "cancel_order", "dd" * 16, SPOT, dict(account="SPOT_PRIMARY", vt_orderid=result["vt_orderid"])
        )
    assert len(packets) == 2 and packets[1]["method"] == "order.cancel"
    assert packets[1]["params"]["orderId"] == 55
    pm.portfolio.recover()
    req = pm.rest_api.queue.get_nowait()
    assert req.method == "GET" and req.path.endswith("/userTrades")
    req.callback(
        [dict(symbol="QQQUSDT", id=42, orderId=99, side="BUY", price="2.1", qty="1", time=1000)], req
    )
    assert pm.portfolio.records["cursors"] == {"QQQUSDT": 42}
    wait_for(lambda: len(gateway.main.get_all_trades()) == 1)
    assert gateway.main.get_all_trades()[0].orderid == key


def test_portfolio_cold_depth_and_resubscribe_without_a_ticker(gateway):
    from datetime import datetime, timezone

    from vnpy.trader.object import SubscribeRequest

    gateway = gateway.main.gateways[PM]
    market = gateway.um_md_api
    market.kline_stream = False
    packets, ticks = [], []
    gateway.on_tick = ticks.append
    for connection in (market, market.public_api):
        connection.wsapp = SimpleNamespace(sock=SimpleNamespace(connected=True))
        connection.send_packet = packets.append
    req = SubscribeRequest("QQQUSDT_SWAP_BINANCE", Exchange.GLOBAL)
    event_time = 1790000000000
    packet = {"stream": "qqqusdt@depth10", "data": {"E": event_time, "b": [["20", "1"]], "a": [["21", "2"]]}}
    for cycle in range(2):
        gateway.subscribe(req)
        gateway.subscribe(req)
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


def test_portfolio_reconnect_and_hedge_snapshot(gateway):
    gate = gateway.main.gateways[PM]
    gate.user_api.on_disconnected(1000, "ignored")
    assert not gateway.status.snapshot()[PM]["user_stream_connected"]
    gate.user_api.on_connected()
    requests = list(gate.rest_api.queue.queue)
    assert requests and all(r.method == "GET" for r in requests)
    for r in requests:
        if r.path.endswith("/positionSide/dual"):
            r.callback({"dualSidePosition": True}, r)
        elif r.path.endswith("/positionRisk"):
            data = (
                [
                    dict(
                        symbol="QQQUSDT",
                        positionSide=side,
                        positionAmt=amount,
                        entryPrice="1",
                        unRealizedProfit="0",
                    )
                    for side, amount in (("LONG", "2"), ("SHORT", "-3"))
                ]
                if "/um/" in r.path
                else []
            )
            r.callback(data, r)
    assert gate.portfolio.hedged and not gateway.snapshot()["gateways"][PM]["trading_ready"]
    wait_for(lambda: len(gateway.main.get_all_positions()) == 2)
    assert {p.direction.name: p.volume for p in gateway.main.get_all_positions()} == {"LONG": 2, "SHORT": 3}
    gate.user_api.on_packet({"e": "listenKeyExpired"})
    assert not gateway.status.snapshot()[PM]["user_stream_connected"]


def test_replay_existing_journal(gateway):
    import hashlib
    import json

    gate = gateway.main.gateways[PM]
    pm = gate.portfolio
    settings = gateway.entry(PM)["setting"]
    path = gateway.root / ".vntrader" / ("portfolio-" + PM + ".json")
    order = dict(
        symbol="QQQUSDT",
        clientOrderId="old",
        orderId=45,
        status="FILLED",
        side="BUY",
        type="LIMIT",
        timeInForce="GTX",
        price="1",
        origQty="1",
        executedQty="1",
        time=1000,
    )
    trade = dict(symbol="QQQUSDT", orderId=45, id=77, side="BUY", price="1", qty="1", time=1000)
    path.write_text(
        json.dumps(
            dict(
                identity=hashlib.sha256(b"example").hexdigest(),
                orders={"QQQUSDT:old": order},
                trades={"QQQUSDT:77": trade},
                cursors={"QQQUSDT": 77},
            )
        )
    )
    with pytest.raises(ValueError, match="MISMATCH"):
        pm.connect(dict(settings, **{"API Key": "wrong"}))
    pm.connect(settings)
    pm.restore({"symbols": list(pm.rules.values())})
    wait_for(lambda: gateway.main.get_trade(PM + ".QQQUSDT:77") is not None)
    assert gateway.main.get_order(PM + ".QQQUSDT:old").status.name == "ALLTRADED"
    req = gate.rest_api.queue.get_nowait()
    assert req.method == "GET" and req.params["fromId"] == 78


def test_incomplete_open_orders_are_not_ready(gateway):
    gate = gateway.main.gateways[PM]
    gate.rest_api.query_order()
    requests = list(gate.rest_api.queue.queue)
    assert len(requests) == 3
    for req in reversed(requests):
        req.callback([], req)
        assert gateway.status.snapshot()[PM]["orders_initialized"] == ("/um/" in req.path)
    gate.rest_api.query_order()
    for req in list(gate.rest_api.queue.queue)[3:]:
        rows = [dict(symbol="QQQUSDT", type="STOP", timeInForce="GTC")] if "/margin/" in req.path else []
        req.callback(rows, req)
    assert not gateway.status.snapshot()[PM]["orders_initialized"]


def test_stale_batches_after_disconnect_do_not_confirm_empty(gateway):
    pm = gateway.main.gateways[PM]
    pm.query_position()
    pm.query_account()
    requests = list(pm.rest_api.queue.queue)
    assert len(requests) == 4
    pm.user_api.on_error(ConnectionError())
    for req in requests:
        req.callback([] if req.path.endswith("positionRisk") else {}, req)
    status = gateway.status.snapshot()[PM]
    assert not any(status[key] for key in ("positions_initialized", "account_initialized", "authenticated"))
    assert not pm.portfolio.one_way()
    for table in ("accounts", "positions"):
        assert gateway.snapshots.view(PM, table)["state"] != "live"
