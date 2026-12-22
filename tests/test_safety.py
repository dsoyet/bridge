import pytest

from bridge.service import Runtime
from bridge.safety import Policy, TradingDisabled
from conftest import configuration


def test_native_gateways_and_all_send_boundaries_default_readonly(tmp_path):
    runtime = Runtime(configuration(tmp_path, native=(0,1,2,3)))
    try:
        assert not runtime.cfg["allow_connections"]
        with pytest.raises(PermissionError):
            runtime.connect_gateway("CTP_LIVE")
        for gateway in runtime.main.gateways.values():
            for method in ("send_order", "cancel_order", "send_quote", "cancel_quote"):
                with pytest.raises(TradingDisabled):
                    getattr(gateway, method)(None)
        with pytest.raises(TradingDisabled):
            runtime.main.send_order(None, "CTP_LIVE")
        with pytest.raises(TradingDisabled):
            runtime.main.cancel_order(None, "CTP_LIVE")
        with pytest.raises(TradingDisabled):
            runtime.main.gateways["CTP_LIVE"].td_api.reqOrderInsert({}, 0)
        with pytest.raises(TradingDisabled):
            runtime.main.gateways["CTP_LIVE"].td_api.reqOrderAction({}, 0)
        ib = runtime.main.gateways["IB_LIVE"].api.client
        with pytest.raises(TradingDisabled):
            ib.placeOrder(0, None, None)
        with pytest.raises(TradingDisabled):
            ib.cancelOrder(0, None)
        for name in ("BINANCE_SPOT_LIVE", "BINANCE_PM_LIVE"):
            g = runtime.main.gateways[name]
            with pytest.raises(TradingDisabled):
                g.rest_api.add_request("POST", "/fapi/v1/order", lambda x: None)
            with pytest.raises(TradingDisabled):
                g.rest_api.request("DELETE", "/fapi/v1/order")
            socket = g.trade_api if name == "BINANCE_SPOT_LIVE" else g.user_api
            with pytest.raises(TradingDisabled):
                socket.send_packet({"method": "order.place"})
            with pytest.raises(TradingDisabled):
                socket.send_packet({"method": "order.cancel"})
        assert not runtime.rpc.start("tcp://0.0.0.0:4101", "tcp://0.0.0.0:4102")
    finally:
        runtime.close()


@pytest.mark.parametrize(
    "method,path",
    [
        ("POST", "/fapi/v1/leverage"),
        ("POST", "/fapi/v1/positionSide/dual"),
        ("POST", "/fapi/v1/marginType"),
        ("POST", "/sapi/v1/futures/transfer"),
    ],
)
def test_account_mutations_always_blocked(method, path):
    for live in (True, False):
        with pytest.raises(TradingDisabled):
            Policy(live).rest(method, path)


def test_redaction_and_stream_lifecycle():
    policy = Policy()
    policy.remember(
        {
            "API Key": "secret-key",
            "API Secret": "secret-value",
            "密码": "password-value",
        }
    )
    text = policy.redact(
        "secret-key secret-value password-value signature=abc wss://host/ws/listen-token"
    )
    assert all(
        v not in text
        for v in ("secret-key", "secret-value", "password-value", "abc", "listen-token")
    )
    policy.rest("GET", "/fapi/v3/account")
    policy.rest("POST", "/fapi/v1/listenKey")
    policy.packet({"method": "userDataStream.subscribe.signature"})
