"""Native account bindings. Execution authorization is server-wide."""


def trading_account(gateway, kind):
    if kind == "mock":
        return "USD"
    if kind == "binance_spot":
        return "SPOT_PRIMARY"
    if kind == "binance_portfolio":
        return "PORTFOLIO_USD"
    if kind == "ib":
        return "IB_PRIMARY" if gateway.api.account and gateway.api.account == gateway.source_account else None
    if kind == "ctp":
        api = gateway.td_api
        return "CTP_PRIMARY" if api.login_status and api.userid and api.userid == gateway.source_account else None
    return getattr(gateway, "source_account", None) if kind == "qmt" else None


def trading_ready(runtime, name, row, account):
    """Common readiness for status, capabilities and the last pre-dispatch check."""
    if (
        runtime.closed
        or not runtime.policy.allow_trading
        or not account
        or row["state"] != "READY"
        or not row["authenticated"]
        or not row["account_initialized"]
        or not row["positions_initialized"]
        or not row.get("trading_ready", True)
    ):
        return False
    kind = row["kind"]
    gate = runtime.main.gateways[name]
    if kind == "binance_spot":
        return row["orders_initialized"] and row["user_stream_connected"] and gate.spot_orders.can_trade
    if kind in ("ib", "qmt", "mock") and not (row["orders_initialized"] and row["trades_initialized"]):
        return False
    if kind == "binance_portfolio" and not (
        row["orders_initialized"]
        and row["user_stream_connected"]
        and gate.portfolio.one_way()
        and gate.portfolio.account_normal
        and not gate.portfolio.uncertain
    ):
        return False
    return all(runtime.snapshots.view(name, table)["state"] == "live" for table in ("accounts", "positions"))
