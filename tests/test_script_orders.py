"""Private execution channel with simulated broker responses."""

import json
import socket
from uuid import uuid4
from unittest.mock import Mock
from types import SimpleNamespace

import pytest

from bridge.orders import Orders, capabilities
from bridge.execution import ExecutionListener
from test_order_rpc import setup_rpc, G


def fixture(folder):
    base, gate, _ = setup_rpc(folder)
    gate.gateway_name = G
    gate.hedged = False
    gate.prepare_order = Mock(return_value={"symbol": "PAIR"})
    gate.place_prepared_order.side_effect = None
    runtime = base.runtime
    runtime.snapshots = SimpleNamespace(
        view=lambda *_: {"state": "live", "items": [dict(accountid="PORTFOLIO_USD", available=1000)]}
    )
    runtime.cfg = {"name": "test"}
    return runtime, gate, Orders(runtime)


def order():
    return dict(
        account="PORTFOLIO_USD",
        vt_symbol="PAIR.GLOBAL",
        direction="LONG",
        offset="OPEN",
        order_type="LIMIT",
        price="1.25",
        volume="12",
        time_in_force="GTX",
        post_only=True,
        reduce_only=False,
    )


def test_execution_channel(tmp_path):
    runtime, gate, _ = fixture(tmp_path)
    listener = ExecutionListener(runtime, dict(host="127.0.0.1", port=0, source="127.0.0.1"))
    key = uuid4().hex

    def send(payload, method="send_order", gateway=G):
        with socket.create_connection(listener.server.server_address, timeout=5) as s:
            s.sendall(
                (json.dumps(dict(instance="test", method=method, args=[key, gateway, payload])) + "\n").encode()
            )
            return json.loads(s.makefile("rb").readline())

    try:
        assert send(order(), "approve")["state"] == "REJECTED"
        assert send(order(), gateway="OTHER")["state"] == "REJECTED"
        a = send(order())
        assert a["state"] == "PENDING" and a["vt_orderid"].startswith(G + ".")
        assert send(order())["vt_orderid"] == a["vt_orderid"]
        assert send(order() | dict(volume="1"))["code"] == "CONFLICTING_CLIENT_ORDER_ID"
        assert gate.prepare_order.call_args.args[0].extra == {"post_only": True}
        gate.place_prepared_order.assert_called_once()
        runtime.main.get_order = Mock(
            return_value=SimpleNamespace(
                gateway_name=G,
                is_active=lambda: True,
                orderid="manual",
                create_cancel_request=lambda: "native",
            )
        )
        gate.cancel_order = Mock()
        key = uuid4().hex
        assert send({"account": "PORTFOLIO_USD", "vt_orderid": G + ".manual"}, "cancel_order")["gateway_received"]
        gate.cancel_order.assert_called_once_with("native")
    finally:
        listener.close()


def test_no_replay_and_native_parameters(tmp_path):
    runtime, gate, orders = fixture(tmp_path)
    gate.place_prepared_order.side_effect = TimeoutError
    key = uuid4().hex
    payload = order() | dict(
        offset="CLOSE",
        reduce_only=True,
        post_only=False,
        time_in_force=None,
        order_type="MARKET",
        price=None,
    )
    assert orders.route("send_order", key, G, payload)["state"] == "UNKNOWN"
    assert Orders(runtime).route("send_order", key, G, payload)["state"] == "UNKNOWN"
    gate.place_prepared_order.assert_called_once()
    result = orders.operation(key, G, "PORTFOLIO_USD")
    gate.records["orders"][result["order_key"]] = dict(status="PARTIALLY_FILLED", orderId=123)
    assert orders.operation(key, G, "PORTFOLIO_USD")["state"] == "PARTIALLY_FILLED"
    assert orders.operation(key, G, "OTHER")["state"] == "UNKNOWN"
    assert gate.prepare_order.call_args.args[0].offset.name == "CLOSE"
    assert capabilities(runtime, G)["reduce_only"]
    gate.hedged = True
    with pytest.raises(ValueError, match="ONE_WAY"):
        orders.route("send_order", uuid4().hex, G, payload)
    orders.route("send_order", uuid4().hex, G, payload | {"reduce_only": False})
    assert gate.prepare_order.call_args.args[0].offset.name == "CLOSE"
    gate.place_prepared_order.reset_mock()
    gate.hedged = False
    gate.prepare_order.side_effect = ValueError("INVALID_PRICE_TICK_OR_RANGE")
    with pytest.raises(ValueError, match="INVALID_PRICE"):
        orders.route("send_order", uuid4().hex, G, order())
    gate.place_prepared_order.assert_not_called()


@pytest.mark.parametrize("actor", ["bridge", "scripttrader"])
def test_historical_request_keeps_actor_and_does_not_replay(tmp_path, actor):
    from contextlib import closing

    runtime, gate, orders = fixture(tmp_path)
    key = uuid4().hex
    result = orders.route("send_order", key, G, order())
    with closing(orders.connect()) as db, db:
        db.execute("UPDATE intents SET actor=? WHERE id=?", (actor, key))
    gate.records["orders"][result["order_key"]] = dict(status="FILLED", orderId=123)
    restored = Orders(runtime)
    assert restored.route("send_order", key, G, order())["state"] == "FILLED"
    with pytest.raises(PermissionError, match="CONFLICTING_CLIENT_ORDER_ID"):
        restored.route("send_order", key, G, order() | {"price": "2"})
    gate.place_prepared_order.assert_called_once()
    with closing(restored.connect()) as db:
        assert tuple(
            db.execute("SELECT actor,code FROM audit WHERE request_id=? ORDER BY rowid DESC", (key,)).fetchone()
        ) == (actor, "FILLED")


def test_final_check_after_preparation_blocks_dispatch(tmp_path):
    runtime, gate, orders = fixture(tmp_path)

    def interrupt(req):
        runtime.policy.allow_trading = False
        return {"symbol": "PAIR"}

    gate.prepare_order.side_effect = interrupt
    key = uuid4().hex
    assert orders.route("send_order", key, G, order())["state"] == "UNKNOWN"
    runtime.policy.allow_trading = True
    assert orders.route("send_order", key, G, order())["state"] == "UNKNOWN"
    gate.place_prepared_order.assert_not_called()
