from datetime import datetime, timedelta, timezone
from time import monotonic

import pytest

from vnpy.rpc import RpcClient
from vnpy.rpc.client import RemoteException
from vnpy.trader.object import HistoryRequest
from vnpy.trader.constant import Exchange, Interval

from conftest import wait_for


def test_native_rpc_and_gateway_entries_block_trades(runtime):
    client = RpcClient()
    client._socket_req.connect(runtime.cfg["rpc"]["rep"])
    try:
        assert len(client.get_all_accounts(timeout=2000)) == 2
        assert len(client.get_all_positions(timeout=2000)) == 2
        for method in ("send_order", "cancel_order"):
            with pytest.raises(RemoteException, match="KeyError"):
                getattr(client, method)(None, "CTP_LIVE", timeout=2000)
        assert not runtime.main.gateways["CTP_LIVE"].requests
        assert not runtime.main.gateways["CTP_LIVE"].cancels
    finally:
        client._context.destroy(linger=0)
        assert client._socket_req.closed and client._socket_sub.closed


def test_rpc_reports_native_tick_freshness_and_lease(runtime, monkeypatch):
    monkeypatch.setattr(runtime.main.gateways["CTP_LIVE"], "unsubscribe", None)
    client = RpcClient()
    client._socket_req.connect(runtime.cfg["rpc"]["rep"])
    name = "CTP_LIVE"
    symbol = name + "_SYMBOL"
    vt_symbol = symbol + ".LOCAL"
    try:
        assert client.get_market_data_state(name, vt_symbol)["state"] == "not_subscribed"
        lease = client.acquire_market_data(name, vt_symbol, False)["lease_id"]
        assert client.renew_market_data(lease)
        wait_for(lambda: client.get_market_data_state(name, vt_symbol)["state"] == "live")
        state = client.get_market_data_state(name, vt_symbol)
        assert state["requested_at"] and state["received_at"]
        assert state["tick"].last_price == client.get_tick(vt_symbol).last_price == 100
        assert state["unsubscribe_reason"] == "NO_GATEWAY_LEVEL_UNSUBSCRIBE_RPC"
        with runtime.mutex:
            # UTC wall-clock correction must not make a two-minute-old tick fresh.
            previous = runtime.market_receipts[(name, vt_symbol)]
            runtime.market_receipts[(name, vt_symbol)] = (
                datetime.now(timezone.utc) + timedelta(hours=1),
                monotonic() - 120,
                *previous[2:],
            )
        assert client.get_market_data_state(name, vt_symbol)["state"] == "stale"
        assert client.release_market_data(lease)["upstream"] == "retained_unsupported"
        runtime.status.disconnected(name)
        assert client.get_market_data_state(name, vt_symbol)["state"] == "disconnected"
        request = HistoryRequest(symbol, Exchange.LOCAL, datetime.now(timezone.utc), interval=Interval.MINUTE)
        with pytest.raises(RemoteException, match="HISTORY_UNSUPPORTED"):
            client.query_history(request, name)
        with pytest.raises(RemoteException, match="TRADE_HISTORY_TRACKING_UNSUPPORTED"):
            client.track_trade_history(name, vt_symbol)
    finally:
        client._context.destroy(linger=0)
        assert client._socket_req.closed and client._socket_sub.closed


def test_market_leases_share_limit_expire_and_report_unsupported(runtime, monkeypatch):
    name = "CTP_LIVE"
    symbol = name + "_SYMBOL.LOCAL"
    gateway = runtime.main.gateways[name]
    monkeypatch.setattr(gateway, "unsubscribe", None)
    clock = iter([10] * 100)
    monkeypatch.setattr("bridge.market_leases.monotonic", lambda: next(clock, 10))
    leases = runtime.market_leases
    leases.limits.update(max_leases=2, max_symbols_per_gateway=1)
    with pytest.raises(NotImplementedError, match="MARKET_SUBSCRIPTION_NOT_RELEASABLE"):
        leases.acquire(name, symbol, True)
    first = leases.acquire(name, symbol, False)["lease_id"]
    second = leases.acquire(name, symbol, False)["lease_id"]
    assert first != second and len(gateway.subscriptions) == 1
    with pytest.raises(RuntimeError, match="MARKET_SUBSCRIPTION_LIMIT"):
        leases.acquire(name, symbol, False)
    assert leases.release(first)["upstream"] == "shared"
    assert leases.release(second)["upstream"] == "retained_unsupported"
    unsubscribed = []
    monkeypatch.setattr(gateway, "unsubscribe", unsubscribed.append, raising=False)
    third = leases.acquire(name, symbol, True)["lease_id"]
    monkeypatch.setattr("bridge.market_leases.monotonic", lambda: 100)
    leases.expire()
    assert not leases.release(third)["released"]
    assert len(unsubscribed) == 1 and not leases.upstream


def test_bestmcp_read_contract(runtime):
    client = RpcClient()
    client._socket_req.connect(runtime.cfg["rpc"]["rep"])
    try:
        g = "CTP_LIVE"
        assert client.get_server_status(timeout=2000)["gateways"][g]["state"] == "READY"
        wallet = client.get_wallet_balances(g, "USDT", timeout=2000)
        assert not wallet["ok"] and wallet["total"] is None and wallet["wallets"] == []
        assert wallet["error"] == "BINANCE_SPOT_OFFLINE" and wallet["queried_at"]
        snapshot = client.get_gateway_snapshot(g, timeout=2000)
        for table in ("accounts", "positions"):
            evidence = snapshot["account_positions"][table]
            assert evidence["state"] == "live" and evidence["sync_complete"] and evidence["items"]
        assert snapshot["orders"] == snapshot["trades"] == snapshot["active_orders"] == []
        history = client.get_trade_history_status(g, None, timeout=2000)
        assert history["initialized"] and history["scope"] is None
        assert client.get_income_history(g, {}, timeout=2000)["error"] == "INCOME_UNSUPPORTED"
        assert (
            client.get_income_history([g, "BINANCE_SPOT_LIVE"], {}, timeout=2000)["error"]
            == "INVALID_INCOME_GATEWAYS"
        )
        for method in (
            "send_order",
            "cancel_order",
            "preview_trading_intent",
            "execute_trading_intent",
            "preview_qmt_intent",
            "wake_clients",
            "subscribe",
            "get_income_summary",
        ):
            with pytest.raises(RemoteException, match="KeyError"):
                getattr(client, method)(timeout=2000)
    finally:
        client._context.destroy(linger=0)


def test_ctp_commission_rpc_uses_gateway_callback(monkeypatch):
    from types import SimpleNamespace
    from vnpy.event import EventEngine
    from bridge.rpc import CentralRpcEngine

    ctp = pytest.importorskip("vnpy_ctp")
    gateway = ctp.CtpGateway(EventEngine(), "CTP")
    gateway.enable_sync()
    api = gateway.td_api
    api.userid, api.brokerid, api.login_status = "TEST", "B", True
    contract = SimpleNamespace(symbol="a2705", vt_symbol="a2705.DCE", gateway_name="CTP")
    runtime = SimpleNamespace(contract=lambda name, symbol: contract if symbol == contract.vt_symbol else None)
    engine = SimpleNamespace(main_engine=SimpleNamespace(gateways={"CTP": gateway}, runtime=runtime),
                             read_on_event_thread=lambda task: task())

    def query(payload, request_id):
        rates = {side + "RatioBy" + unit: 0.2 for side in ("Open", "Close", "CloseToday")
                 for unit in ("Money", "Volume")}
        api.onRspQryInstrumentCommissionRate(payload | rates, {}, request_id, True)
        return 0

    monkeypatch.setattr(api, "reqQryInstrumentCommissionRate", query)
    try:
        result = CentralRpcEngine.get_commission_rate(engine, "CTP", "A2705.DCE")
        assert result["account"] == "TEST" and result["vt_symbol"] == contract.vt_symbol
        assert result["gateway"] == "CTP" and result["CloseTodayRatioByVolume"] == 0.2
    finally:
        gateway.close()
