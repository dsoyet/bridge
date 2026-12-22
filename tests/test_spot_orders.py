from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from bridge.spot_orders import SpotOrders


def test_spot_native_order_rules_and_cancel_reconciliation():
    api = Mock()
    contract = SimpleNamespace(name="TESTUSDT", exchange="GLOBAL")
    gateway = SimpleNamespace(rest_api=api, gateway_name="SPOT", get_contract_by_symbol=lambda _: contract)
    orders = SpotOrders(gateway)
    orders.contracts({"symbols": [{
        "symbol": "TESTUSDT", "baseAsset": "TEST", "quoteAsset": "USDT",
        "status": "TRADING", "isSpotTradingAllowed": True,
        "filters": [
            {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "100", "tickSize": "0.01"},
            {"filterType": "LOT_SIZE", "minQty": "0.1", "maxQty": "2000", "stepSize": "0.1"},
            {"filterType": "MIN_NOTIONAL", "minNotional": "5"},
        ],
    }]})
    orders.account({"canTrade": True, "balances": [{"asset": "USDT", "free": "20"}]})
    request = SimpleNamespace(symbol="TEST", exchange="GLOBAL", price=Decimal("5.01"),
                              volume=Decimal("1.2"), direction=SimpleNamespace(name="LONG"))
    params, _ = orders.prepare(request, "GTC")
    assert params["price"] == "5.01" and params["quantity"] == "1.2"
    request.volume = Decimal("1.21")
    with pytest.raises(ValueError, match="SPOT_NATIVE_PRICE_OR_QUANTITY_RULE"):
        orders.prepare(request, "GTC")
    api.add_request.assert_not_called()

    orders.place_prepared_order(params, "ref")
    assert api.add_request.call_args.args == ("POST", "/api/v3/order")
    assert api.add_request.call_args.kwargs["params"]["newClientOrderId"] == "ref"
    orders.open_orders([{"symbol": "TESTUSDT", "clientOrderId": "ref", "orderId": 42, "status": "NEW"}])
    key = orders.cancel_key(SimpleNamespace(symbol="TEST", orderid="ref"))
    orders.cancel(key)
    assert api.add_request.call_args.kwargs["params"] == {"symbol": "TESTUSDT", "orderId": "42"}
    assert orders.reconcile_intent(key, "cancel", "SPOT.ref") is None
    assert api.add_request.call_args.args == ("GET", "/api/v3/order")
    api.add_request.call_args.kwargs["callback"]({"orderId": 42, "status": "CANCELED"}, None)
    assert orders.reconcile_intent(key, "cancel", "SPOT.ref") == ("CANCELLED", "SPOT.ref")
