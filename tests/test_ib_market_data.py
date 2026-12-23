from unittest.mock import Mock

import pytest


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
    api.managedAccounts(api.account)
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

    from bridge.executions import attach_history

    monkeypatch.chdir(tmp_path)
    gateway = IbGateway(EventEngine(), "IB")
    observed = gateway.on_order = Mock()
    api = gateway.api
    api.account, api.clientid = "SIM_ACCOUNT", 21
    gateway.enable_sync()
    attach_history(gateway, tmp_path / "snapshots.sqlite3", {}, "ib", None)
    ib_orders = gateway.ib_orders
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
    assert gateway.execution_view("orders")[0].orderid == order.orderid
    native.clientId = 21
    native.permId = 849
    api.status = True
    api.openOrder(1000, contract, native, OrderState())
    own_order = observed.call_args.args[0]
    assert ib_orders.cancelable(own_order)
    gateway.cancel_order = Mock()
    ib_orders.cancel(own_order)
    assert gateway.cancel_order.call_args.args[0].orderid == "1000"
