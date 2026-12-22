import inspect

from bridge.service import Runtime
from conftest import configuration, wait_for
import pytest


def test_one_gateway_failure_does_not_block_others_and_instance_lock(tmp_path):
    cfg = configuration(tmp_path)
    cfg["gateways"][0]["setting"]={"fail":True}
    runtime = Runtime(cfg)
    try:
        wait_for(
            lambda: runtime.status.snapshot()["CTP_LIVE"]["state"] == "WAITING_MANUAL"
        )
        wait_for(
            lambda: runtime.status.snapshot()["BINANCE_SPOT_LIVE"]["state"] == "READY"
        )
        wait_for(lambda: len(runtime.main.get_all_accounts()) == 1)
        from filelock import Timeout

        with pytest.raises(Timeout):
            Runtime(cfg)
    finally:
        runtime.close()


def test_ib_native_cached_contract_restores_configured_gateway(tmp_path):
    runtime = Runtime(configuration(tmp_path, native=(3,)))
    try:
        from vnpy.trader.object import ContractData
        from vnpy.trader.constant import Exchange, Product

        gateway = runtime.main.gateways["IB_LIVE"]
        contract = ContractData(
            symbol="AAPL-USD-STK",
            exchange=Exchange.SMART,
            name="Apple",
            product=Product.EQUITY,
            size=1,
            pricetick=0.01,
            gateway_name="IB_LIVE",
        )
        gateway.api.contracts = {contract.vt_symbol: contract}
        gateway.api.ib_contracts = {}
        gateway.api.save_contract_data()
        gateway.api.load_contract_data()
        wait_for(lambda: runtime.main.get_contract(contract.vt_symbol) is not None)
        restored = runtime.main.get_contract(contract.vt_symbol)
        assert restored.gateway_name == "IB_LIVE"
        assert restored.native_cached_gateway_name == "IB"
        assert gateway.api.contracts[contract.vt_symbol].gateway_name == "IB"
    finally:
        runtime.close()
    assert not runtime.lock.is_locked


def test_ctp_native_empty_last_callback_confirms_zero_snapshot(tmp_path):
    runtime = Runtime(configuration(tmp_path, native=(0,)))
    try:
        from vnpy.trader.object import PositionData
        from vnpy.trader.constant import Exchange, Direction

        gateway = runtime.main.gateways["CTP_LIVE"]
        gateway.on_position(
            PositionData(
                symbol="c2701",
                exchange=Exchange.DCE,
                direction=Direction.LONG,
                volume=2,
                gateway_name=gateway.gateway_name,
            )
        )
        wait_for(lambda: len(runtime.main.get_all_positions()) == 1)
        # Actual installed callback chain, not a rewritten CTP implementation.
        gateway.td_api.onRspQryInvestorPosition({}, {"ErrorID": 0}, 1, True)
        wait_for(lambda: runtime.main.get_all_positions()[0].volume == 0)
        assert runtime.status.snapshot()["CTP_LIVE"]["positions_initialized"]
        assert (
            "last"
            in inspect.signature(gateway.td_api.onRspQryTradingAccount).parameters
        )
    finally:
        runtime.close()


def test_ctp_transient_auth_errors_retry_and_stop_after_success_disconnect_or_limit(monkeypatch):
    from types import SimpleNamespace

    from bridge import gateways

    now = 0
    monkeypatch.setattr(gateways, "time", SimpleNamespace(monotonic=lambda: now))
    timer_handlers = set()
    requests = []
    state = {}
    api = SimpleNamespace(
        authenticate=lambda: requests.append(now),
        onFrontConnected=lambda: None,
        onFrontDisconnected=lambda reason: None,
        onRspAuthenticate=lambda data, error, reqid, last: None,
    )
    gateway = SimpleNamespace(
        td_api=api,
        event_engine=SimpleNamespace(
            register=lambda name, handler: timer_handlers.add(handler),
            unregister=lambda name, handler: timer_handlers.remove(handler),
        ),
        close=lambda: None,
        write_log=lambda message: None,
    )
    gateways.retry_ctp_authentication(gateway, state.update)
    timer, = timer_handlers

    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 7}, 1, True)
    assert state["error_code"] == "CTP_AUTH_FRONT_NOT_READY"
    assert state["ctp_auth_error_id"] == 7
    now = 14
    timer(None)
    assert not requests
    now = 15
    timer(None)
    api.onRspAuthenticate({}, {"ErrorID": 8}, 2, True)
    now = 75
    timer(None)
    api.onRspAuthenticate({}, {"ErrorID": 7}, 3, True)
    now = 200
    timer(None)
    assert requests == [15, 75]
    assert state["state"] == "AUTHENTICATION_FAILED"

    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 7}, 4, True)
    api.onFrontDisconnected(4097)
    now = 300
    timer(None)
    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 63}, 5, True)
    now = 400
    timer(None)
    assert requests == [15, 75]
    assert state["ctp_auth_error_id"] == 63

    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 8}, 6, True)
    now = 415
    timer(None)
    api.onRspAuthenticate({}, {"ErrorID": 0}, 7, True)
    now = 500
    timer(None)
    assert requests == [15, 75, 415]
    assert state["error_code"] is None
    gateway.close()
    assert not timer_handlers


def test_original_currency_available_and_ib_account_filter(tmp_path, monkeypatch):
    runtime = Runtime(configuration(tmp_path, native=(0,3)))
    try:
        ctp = runtime.main.gateways["CTP_LIVE"]
        ctp.source_account = "TEST_CTP"
        ctp.td_api.onRspQryTradingAccount(
            {
                "AccountID": "TEST_CTP",
                "CurrencyID": "CNY",
                "Balance": 100,
                "FrozenMargin": 5,
                "FrozenCash": 0,
                "FrozenCommission": 0,
                "Available": 72,
            },
            {"ErrorID": 0},
            1,
            True,
        )
        wait_for(lambda: len(runtime.main.get_all_accounts()) == 1)
        account = runtime.main.get_all_accounts()[0]
        assert account.available == 72 and account.source_currency == "CNY"
        assert account.source_account == "TEST_CTP"
        ib = runtime.main.gateways["IB_LIVE"]
        ib.api.account = ib.source_account = "TEST_IB"
        from ibapi.contract import Contract
        from ibapi.order import Order
        from ibapi.order_state import OrderState

        contract = Contract()
        contract.symbol = "AAPL"
        contract.secType = "STK"
        contract.currency = "USD"
        contract.exchange = "SMART"
        order = Order()
        order.account = "OTHER"
        order.orderType = "LMT"
        order.action = "BUY"
        order.totalQuantity = 1
        order.lmtPrice = 100
        ib.api.openOrder(1, contract, order, OrderState())
        assert not ib.api.orders
        order.account = "TEST_IB"
        ib.api.openOrder(1, contract, order, OrderState())
        wait_for(lambda: len(runtime.main.get_all_orders()) == 1)
        assert runtime.main.get_all_orders()[0].source_account == "TEST_IB"
        ib.api.accountDownloadEnd("OTHER")
        assert not runtime.status.snapshot()["IB_LIVE"]["account_initialized"]
        for method in ("reqPositions", "reqAllOpenOrders", "reqExecutions", "reqCompletedOrders"):
            monkeypatch.setattr(ib.api.client, method, lambda *args: None)
        ib.api.nextValidId(1)
        ib.api.updateAccountValue("NetLiquidation", "100", "USD", "TEST_IB")
        ib.api.accountDownloadEnd("TEST_IB")
        assert runtime.status.snapshot()["IB_LIVE"]["account_initialized"]
    finally:
        runtime.close()


def test_binance_native_empty_query_clears_prior_position(tmp_path):
    runtime = Runtime(configuration(tmp_path, native=(1,2)))
    try:
        from vnpy.trader.object import PositionData
        from vnpy.trader.constant import Exchange, Direction

        gateway = runtime.main.gateways["BINANCE_PM_LIVE"]
        gateway.on_position(
            PositionData(
                symbol="BTCUSDT_SWAP_BINANCE",
                exchange=Exchange.GLOBAL,
                direction=Direction.NET,
                volume=2,
                gateway_name=gateway.gateway_name,
            )
        )
        wait_for(lambda: len(runtime.main.get_all_positions()) == 1)
        gateway.rest_api.query_position()
        for _ in range(2):
            req = gateway.rest_api.queue.get_nowait()
            req.callback([], req)
        wait_for(lambda: runtime.main.get_all_positions()[0].volume == 0)
        assert runtime.status.snapshot()[gateway.gateway_name]["positions_initialized"]
    finally:
        runtime.close()


def test_actual_binance_contract_callbacks_separate_spot_and_perpetual(tmp_path):
    runtime = Runtime(configuration(tmp_path, native=(1,2)))
    try:
        data = {
            "symbol": "BTCUSDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                {"filterType": "LOT_SIZE", "minQty": "0.001", "maxQty": "100"},
            ],
        }
        runtime.main.gateways["BINANCE_SPOT_LIVE"].rest_api.on_query_contract(
            {"symbols": [data]}, None
        )
        runtime.main.gateways["BINANCE_PM_LIVE"].rest_api.on_query_um_contract(
            {"symbols": [dict(data, contractType="PERPETUAL")]}
        )
        wait_for(lambda: len(runtime.main.get_all_contracts()) == 2)
        assert {c.vt_symbol for c in runtime.main.get_all_contracts()} == {
            "BTCUSDT_SPOT_BINANCE.GLOBAL",
            "BTCUSDT_SWAP_BINANCE.GLOBAL",
        }
        assert all(c.name == "BTCUSDT" for c in runtime.main.get_all_contracts())
    finally:
        runtime.close()


def test_binance_pending_subscriptions_survive_disconnect():
    from types import SimpleNamespace
    pytest.importorskip("websocket")
    from websocket import WebSocketConnectionClosedException
    from bridge.gateways import defer_disconnected_subscriptions

    api = SimpleNamespace(wsapp=None, new_channels=["btcusdt@ticker"])
    calls = []

    def send():
        calls.append(True)
        if len(calls) == 1:
            raise WebSocketConnectionClosedException("closed")
        api.new_channels.clear()

    api.subscribe_new_channels = send
    defer_disconnected_subscriptions(api)
    api.subscribe_new_channels()
    assert not calls and api.new_channels
    api.wsapp = SimpleNamespace(sock=SimpleNamespace(connected=True))
    api.subscribe_new_channels()
    assert api.new_channels
    api.subscribe_new_channels()
    assert not api.new_channels and len(calls) == 2


def test_spot_stream_endpoint_changes_only_known_bare_url():
    from types import SimpleNamespace
    from bridge.gateways import fix_spot_stream_endpoint

    hosts = []
    api = SimpleNamespace(init=lambda host, **kwargs: hosts.append(host))
    fix_spot_stream_endpoint(api)
    api.init("wss://stream.binance.com:443")
    api.init("wss://stream.testnet.binance.vision/ws")
    assert hosts == [
        "wss://stream.binance.com:443/ws",
        "wss://stream.testnet.binance.vision/ws",
    ]
