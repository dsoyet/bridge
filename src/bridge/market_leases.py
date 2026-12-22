"""Serialize bounded market subscriptions on the vn.py event thread."""

from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4


def market_limits(config):
    defaults = {"max_symbols_per_gateway": 16, "max_leases": 128, "idle_seconds": 30}
    limits = config.get("market_data", {})
    if not isinstance(limits, dict) or limits.keys() - defaults.keys():
        raise ValueError("Invalid market_data settings")
    result = defaults | limits
    if any(type(value) is not int or not 1 <= value <= 3600 for value in result.values()):
        raise ValueError("Market data settings must be integers from 1 to 3600")
    return result


def market_connected(row, vt_symbol):
    if row["kind"] == "binance_portfolio":
        from vnpy_binance.portfolio_gateway import get_market_type

        market = get_market_type(vt_symbol.split(".")[0]).value
        if market != "um":
            return row.get(market + "_market_data_connected", False)
    return row["market_data_connected"]


class MarketLeases:
    def __init__(self, runtime):
        self.runtime = runtime
        self.limits = market_limits(runtime.cfg)
        self.leases = {}
        self.upstream = {}

    def acquire(self, name, vt_symbol, require_release):
        from vnpy.trader.object import SubscribeRequest

        self.expire()
        runtime = self.runtime
        gateway = runtime.main.gateways.get(name)
        contract = runtime.contract(name, vt_symbol)
        if contract is None or contract.gateway_name != name:
            raise ValueError("CONTRACT_NOT_AVAILABLE")
        if not market_connected(runtime.status.snapshot()[name], vt_symbol):
            raise RuntimeError("MARKET_DISCONNECTED")
        key = name, vt_symbol
        if require_release and not callable(getattr(gateway, "unsubscribe", None)):
            raise NotImplementedError("MARKET_SUBSCRIPTION_NOT_RELEASABLE")
        if len(self.leases) >= self.limits["max_leases"]:
            raise RuntimeError("MARKET_SUBSCRIPTION_LIMIT")
        if key not in self.upstream:
            if sum(item[0] == name for item in self.upstream) >= self.limits["max_symbols_per_gateway"]:
                raise RuntimeError("MARKET_SUBSCRIPTION_LIMIT")
            req = SubscribeRequest(contract.symbol, contract.exchange)
            requested = datetime.now(timezone.utc), monotonic(), req
            runtime.main.subscribe(req, name)
            self.upstream[key] = requested
        lease = uuid4().hex
        self.leases[lease] = (key, monotonic() + self.limits["idle_seconds"])
        return {"lease_id": lease, "idle_seconds": self.limits["idle_seconds"], "state": "requested"}

    def release(self, lease_id):
        lease = self.leases.pop(lease_id, None)
        if lease is None:
            return {"released": False, "upstream": "unknown"}
        key, _ = lease
        if any(other == key for other, _ in self.leases.values()):
            return {"released": True, "upstream": "shared"}
        unsubscribe = getattr(self.runtime.main.gateways[key[0]], "unsubscribe", None)
        if not callable(unsubscribe):
            return {"released": True, "upstream": "retained_unsupported"}
        try:
            _, _, request = self.upstream[key]
            unsubscribe(request)
        except Exception:
            return {"released": True, "upstream": "release_failed"}
        with self.runtime.mutex:
            self.upstream.pop(key)
            self.runtime.market_receipts.pop(key, None)
        return {"released": True, "upstream": "release_requested"}

    def expire(self, event=None):
        now = monotonic()
        with self.runtime.mutex:
            for lease_id, (_, expiry) in list(self.leases.items()):
                if expiry <= now:
                    self.release(lease_id)
