from datetime import datetime, timezone
from threading import RLock
from types import SimpleNamespace
from unittest.mock import Mock

from bridge.orders import Orders
import pytest


G = "BINANCE_PORTFOLIO_LIVE"
A = "PORTFOLIO_USD"


def setup_rpc(root):
    gate = SimpleNamespace(
        gateway_name=G,
        record_lock=RLock(),
        records={"orders": {}},
        uncertain=set(),
        stream_connected=True,
        trading_enabled=True,
        place_prepared_order=Mock(side_effect=TimeoutError),
        rest_api=Mock(),
    )
    entry = {"kind": "binance_portfolio"}
    runtime = SimpleNamespace(
        closed=False,
        root=root,
        policy=SimpleNamespace(allow_trading=True),
        entry=lambda _: entry,
        main=SimpleNamespace(gateways={G: gate}),
        status=SimpleNamespace(
            snapshot_evidence=lambda _: (
                1,
                dict(
                    entry,
                    state="READY",
                    authenticated=True,
                    account_initialized=True,
                    positions_initialized=True,
                    user_stream_connected=True,
                    orders_initialized=True,
                    trades_initialized=True,
                ),
            )
        ),
    )
    rpc = Orders(runtime)
    return rpc, gate, entry


def test_ib_gtc_and_mock_submission(tmp_path):
    rpc, gate, entry = setup_rpc(tmp_path)
    entry["kind"] = "ib"
    rpc.runtime.snapshots = SimpleNamespace(
        view=lambda *_: {
            "items": [{"accountid": "SIM_ACCOUNT.USD", "available": 100}],
            "state": "live",
            "confirmed_at": datetime.now(timezone.utc).isoformat(),
        }
    )
    gate.source_account = "SIM_ACCOUNT"
    gate.api = SimpleNamespace(account="SIM_ACCOUNT")
    gate.ib_orders = Mock()
    gate.ib_orders.prepare.return_value = (
        SimpleNamespace(currency="USD", conId=101, multiplier="1"),
        object(),
        {"quantity_step": "1"},
    )
    gate.ib_orders.reconcile_intent.return_value = None
    order = dict(
        account="IB_PRIMARY",
        offset="NONE",
        time_in_force="GTC",
        post_only=False,
        reduce_only=False,
        vt_symbol="SGOV-USD-STK.SMART",
        price="100.01",
        volume="1",
        order_type="LIMIT",
        direction="LONG",
    )
    request = "01" * 16
    with pytest.raises(PermissionError, match="ACCOUNT_MISMATCH"):
        rpc.route("send_order", request, G, order | {"account": "OTHER"})
    gate.ib_orders.place_prepared_order.assert_not_called()
    for _ in range(2):
        assert rpc.route("send_order", request, G, order)["state"] == "PENDING"
    assert gate.ib_orders.prepare.call_args.args[1] == "GTC"
    gate.ib_orders.place_prepared_order.assert_called_once()


def test_spot_submit_and_cancel_once(tmp_path):
    from bridge.spot_orders import SpotOrders
    from vnpy.trader.constant import Exchange

    rpc, gate, entry = setup_rpc(tmp_path)
    entry["kind"] = "binance_spot"
    gate.get_contract_by_symbol = lambda _: SimpleNamespace(name="PAIR", exchange=Exchange.GLOBAL)
    gate.spot_orders = SpotOrders(gate)
    gate.spot_orders.account(dict(canTrade=True, balances=[dict(asset="USD", free="100")]))
    gate.spot_orders.contracts(
        dict(
            symbols=[
                dict(
                    symbol="PAIR",
                    status="TRADING",
                    isSpotTradingAllowed=True,
                    quoteAsset="USD",
                    filters=[
                        dict(filterType="PRICE_FILTER", minPrice="1", maxPrice="100", tickSize="0.01"),
                        dict(filterType="LOT_SIZE", minQty="1", maxQty="100", stepSize="1"),
                    ],
                )
            ]
        )
    )

    def respond(method, path, params, callback, **kwargs):
        callback(dict(orderId=123, status={"POST": "NEW", "DELETE": "CANCELED"}[method]), None)

    gate.rest_api.add_request.side_effect = respond
    order = dict(
        account="SPOT_PRIMARY",
        vt_symbol="PAIR.GLOBAL",
        direction="LONG",
        offset="NONE",
        order_type="LIMIT",
        price="1.25",
        volume="2",
        time_in_force="GTC",
        post_only=False,
        reduce_only=False,
    )
    result = rpc.route("send_order", "02" * 16, G, order)
    assert result["state"] == "ACCEPTED"
    ref = gate.rest_api.add_request.call_args.kwargs["params"]["newClientOrderId"]
    assert result["vt_orderid"] == G + "." + ref
    rpc.runtime.main.get_order = lambda _: SimpleNamespace(
        gateway_name=G, orderid=ref, symbol="PAIR", is_active=lambda: True
    )
    cancel = dict(account=order["account"], vt_orderid=result["vt_orderid"])
    for _ in range(2):
        assert rpc.route("cancel_order", "03" * 16, G, cancel)["state"] == "CANCELLED"
    assert gate.rest_api.add_request.call_count == 2
    assert gate.rest_api.add_request.call_args.kwargs["params"] == {"symbol": "PAIR", "orderId": "123"}


def test_qmt_waits_for_confirmed_id_without_resubmitting(tmp_path):
    rpc, gate, entry = setup_rpc(tmp_path)
    entry["kind"] = "qmt"
    gate.source_account = "001"
    gate.prepare_order = Mock()
    gate.check_execution_funds = Mock()
    rpc.runtime.instance_id = "offline"
    rpc.runtime.snapshots = SimpleNamespace(view=lambda *_: {"state": "live"})
    rpc.runtime.main.send_order = Mock(return_value="")
    oid = G + ".SSE:123"
    gate.reconcile_intent = Mock(side_effect=[None, ("ACCEPTED", oid)])
    order = dict(
        account="001",
        vt_symbol="600000.SSE",
        direction="LONG",
        offset="OPEN",
        order_type="LIMIT",
        price="10.50",
        volume="100",
        time_in_force="DAY",
        post_only=False,
        reduce_only=False,
    )
    result = rpc.route("send_order", "04" * 16, G, order)
    assert result["state"] == "ACCEPTED" and result["vt_orderid"] == oid
    rpc.runtime.main.send_order.assert_called_once()
    assert rpc.runtime.main.send_order.call_args.args[0].reference == result["order_key"]
    gate.reconcile_intent.assert_called_with(result["order_key"], "submit")
