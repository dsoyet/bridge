from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from bridge.gateways import ib_has_quote


@pytest.mark.parametrize(
    ("bid_price", "bid_size", "ask_price", "last_price", "expected"),
    [
        (-1, 0, -1, -1, False),
        (0, 0, 0, 0, False),
        (-1, -1, -1, -1, False),
        (0, 1, -1, -1, True),
        (-1, 2, -1, -1, True),
        (-8, 0, -1, -1, True),
        (-1, 0, 1.08, -1, True),
        (-1, 0, -1, 1.07, True),
    ],
)
def test_ib_has_quote(bid_price, bid_size, ask_price, last_price, expected):
    tick = SimpleNamespace(
        bid_price_1=bid_price,
        bid_volume_1=bid_size,
        ask_price_1=ask_price,
        ask_volume_1=0,
        last_price=last_price,
        last_volume=0,
    )
    assert ib_has_quote(tick) is expected


def test_ib_recovery_restarts_every_native_snapshot(tmp_path, monkeypatch):
    pytest.importorskip("vnpy_ib")
    from vnpy.event import EventEngine
    from vnpy_ib import IbGateway

    from bridge.gateways import instrument
    from bridge.status import Status

    monkeypatch.chdir(tmp_path)
    gateway = IbGateway(EventEngine(), "IB")
    gateway.api.account = "SIM_ACCOUNT"
    gateway.api.client = Mock()
    status = Status([{"name": "IB", "kind": "ib", "enabled": True}])
    status.connecting("IB")
    policy = Mock()
    policy.redact.side_effect = lambda value: value
    instrument(gateway, "ib", status, policy, lambda *args: True,
               lambda *args: None, snapshots=Mock(path=tmp_path / "snapshots.sqlite3"))
    api = gateway.api
    api.nextValidId(100)
    api.openOrderEnd()
    api.execDetailsEnd(api.reqid)
    api.updateAccountValue("NetLiquidation", "100", "USD", api.account)
    api.accountDownloadEnd(api.account)
    assert status.snapshot()["IB"]["state"] == "READY"
    assert status.snapshot()["IB"]["trades_initialized"]
    api.error(-1, 0, 1100, "test disconnected")
    api.error(-1, 0, 1102, "test restored")
    assert not status.snapshot()["IB"]["trades_initialized"]
    assert api.client.reqAllOpenOrders.call_count == 2
    assert api.client.reqExecutions.call_count == 2
    assert api.client.reqCompletedOrders.call_count == 2
    api.client.reqAccountUpdates.assert_any_call(False, api.account)
    api.client.reqAccountUpdates.assert_called_with(True, api.account)
    api.updateAccountValue("NetLiquidation", "100", "USD", api.account)
    for callback in (api.openOrderEnd, lambda: api.execDetailsEnd(api.reqid),
                     lambda: api.accountDownloadEnd(api.account)):
        callback()
    row = status.snapshot()["IB"]
    assert row["state"] == "READY"
    assert row["orders_initialized"] and row["trades_initialized"]
    assert row["trading_events_connected"] and not row["user_stream_applicable"]
    assert row["error_code"] is None
    generation = row["generation"]
    api.error(-1, 0, 1102, "duplicate recovery notice")
    assert status.snapshot()["IB"]["generation"] == generation
    api.nextValidId(200)
    assert api.client.reqAllOpenOrders.call_count == 2
    api.error(-1, 0, 502, "test failed socket connection")
    assert status.snapshot()["IB"]["error_code"] == "IB_502"
    assert not status.snapshot()["IB"]["trading_events_connected"]
    api.nextValidId(201)
    api.updateAccountValue("NetLiquidation", "100", "USD", api.account)
    api.accountDownloadEnd(api.account)
    assert status.snapshot()["IB"]["state"] == "AUTHENTICATED_INITIALIZING"
    for callback in (api.openOrderEnd, lambda: api.execDetailsEnd(api.reqid)):
        callback()
    assert status.snapshot()["IB"]["state"] == "READY"
    assert status.snapshot()["IB"]["error_code"] is None


def test_ib_external_open_orders_are_visible_but_never_cancelable(tmp_path, monkeypatch):
    pytest.importorskip("vnpy_ib")
    from ibapi.contract import Contract
    from ibapi.order import Order
    from ibapi.order_state import OrderState
    from vnpy.event import EventEngine
    from vnpy_ib import IbGateway

    from bridge.ib_orders import instrument_ib_orders

    monkeypatch.chdir(tmp_path)
    gateway = IbGateway(EventEngine(), "IB")
    observed = gateway.on_order = Mock()
    api = gateway.api
    api.account, api.clientid = "SIM_ACCOUNT", 21
    ib_orders = instrument_ib_orders(gateway, tmp_path / "snapshots.sqlite3")
    native = Order()
    native.account, native.clientId, native.permId = api.account, 0, 847
    native.orderType, native.action, native.tif, native.orderRef = "LMT", "BUY", "GTC", "mobile-reference"
    contract = Contract()
    contract.conId, contract.symbol, contract.exchange = 100, "AAPL", "SMART"
    contract.secType, contract.currency = "STK", "USD"
    ib_orders.begin_open_orders()
    api.openOrder(999, contract, native, OrderState())
    ib_orders.finish_open_orders()
    order = observed.call_args.args[0]
    assert order.orderid == "external-847" and order.time_in_force == "GTC"
    assert ib_orders.active(order) and order.source_order == "external"
    assert api.orderid == 999
    ib_orders.begin_open_orders()
    ib_orders.finish_open_orders()
    assert not ib_orders.active(order)
    assert not ib_orders.cancelable(order)
    assert ib_orders.execution_view("orders")[0].orderid == order.orderid
    native.clientId = 21
    native.permId = 849
    api.status = True
    api.openOrder(1000, contract, native, OrderState())
    own_order = observed.call_args.args[0]
    assert ib_orders.cancelable(own_order)
    gateway.cancel_order = Mock()
    ib_orders.cancel(own_order)
    assert gateway.cancel_order.call_args.args[0].orderid == "1000"


def test_ib_dynamic_contract_and_native_gtc_quantity(tmp_path, monkeypatch):
    pytest.importorskip("vnpy_ib")
    from decimal import Decimal

    from ibapi.contract import ContractDetails
    from vnpy.event import EventEngine
    from vnpy.trader.constant import Direction, Exchange, OrderType
    from vnpy.trader.object import OrderRequest
    from vnpy_ib import IbGateway

    from bridge.ib_orders import instrument_ib_orders

    monkeypatch.chdir(tmp_path)
    gateway = IbGateway(EventEngine(), "IB")
    api = gateway.api
    api.account, api.clientid, api.status = "SIM_ACCOUNT", 21, True
    api.client = Mock()
    state = instrument_ib_orders(gateway)

    def load(reqid, contract):
        assert contract.symbol == "SGOV" and contract.exchange == "SMART"
        details = ContractDetails()
        details.contract = contract
        details.contract.conId = 101
        details.minTick = 0.01
        details.minSize = details.sizeIncrement = Decimal("0.0001")
        pending, rows = state.requests[reqid]
        rows.append(details)
        pending.set()

    api.client.reqContractDetails.side_effect = load
    request = OrderRequest("SGOV-USD-STK", Exchange.SMART, Direction.LONG, OrderType.LIMIT,
                           Decimal("0.0031"), Decimal("100.01"))
    contract, order, rules = state.prepare(request, "GTC")
    assert contract.conId == 101 and order.tif == "GTC"
    assert order.totalQuantity == Decimal("0.0031") and rules["quantity_step"] == "0.0001"
    api.client.placeOrder.assert_not_called()
