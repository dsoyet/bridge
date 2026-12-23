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
        order_lock=RLock(),
        account_normal=True,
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
    gate.account = "SIM_ACCOUNT"
    gate.execution_view = lambda _: []
    gate.ib_orders = Mock()
    gate.ib_orders.prepare.return_value = (
        SimpleNamespace(currency="USD", conId=101, multiplier="1"),
        object(),
        {"quantity_step": "1"},
    )
    gate.ib_orders.find_order.return_value = None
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

    # A transport failure after dispatch must survive a restart without a second submission.
    from vnpy.trader.constant import Status

    gate.ib_orders.place_prepared_order.side_effect = TimeoutError
    lost = "02" * 16
    unknown = rpc.route("send_order", lost, G, order)
    assert unknown["state"] == "UNKNOWN"
    restored = Orders(rpc.runtime)
    assert restored.route("send_order", lost, G, order)["state"] == "UNKNOWN"
    gate.execution_view = lambda _: [
        SimpleNamespace(order_ref=unknown["order_key"], vt_orderid=G + ".101", status=Status.ALLTRADED)
    ]
    recovered = restored.operation(lost, G, "IB_PRIMARY")
    assert recovered["state"] == "FILLED" and recovered["vt_orderid"] == G + ".101"
    assert restored.route("send_order", lost, G, order)["state"] == "FILLED"
    assert gate.ib_orders.place_prepared_order.call_count == 2
