import json
import sqlite3
from types import SimpleNamespace

from conftest import configuration, wait_for
from bridge.service import Runtime
from bridge.snapshots import SnapshotStore
from bridge.status import Status

NAMES = ("ONE", "TWO")
QUIET = SimpleNamespace(info=lambda *args: None, warning=lambda *args: None)


def status_for_test():
    status = Status([dict(name=name, kind="mock", enabled=True) for name in NAMES])
    for name in NAMES:
        status.update(name, network=True, authenticated=True,
                      account_initialized=True, positions_initialized=True)
    return status


def row(name, volume=1):
    return {"gateway_name": name, "vt_positionid": f"{name}.DEMO", "volume": volume}


def publish(store, name, table, rows):
    return store.complete(name, table, store.begin(name, table), rows, "20261207")


def test_complete_empty_replacement_restart_and_gateway_isolation(tmp_path):
    db = tmp_path / "snapshots.sqlite3"
    status = status_for_test()
    store = SnapshotStore(db, status, QUIET)
    try:
        assert store.view("ONE", "positions")["state"] == "unavailable"
        assert not publish(store, "ONE", "accounts", [])
        assert publish(store, "ONE", "accounts", [{"gateway_name": "ONE", "vt_accountid": "ONE.A"}])
        assert publish(store, "ONE", "positions", [row("ONE")])
        assert publish(store, "TWO", "positions", [row("TWO", 7)])
        wait_for(lambda: store.view("ONE", "positions")["snapshot_at"] is not None)
        old = store.begin("ONE", "positions")
        store.fail("ONE", "positions", old)
        assert store.view("ONE", "positions")["items"] == [row("ONE")]
        assert store.view("ONE", "positions")["state"] == "cached"
        assert publish(store, "ONE", "positions", [])
        assert not store.complete("ONE", "positions", old, [row("ONE", 999)])
        wait_for(lambda: store.view("ONE", "positions")["snapshot_at"] is not None)
        status.disconnected("ONE")
        assert not store.complete("ONE", "positions", old, [row("ONE", 999)])
        offline = store.view("ONE", "positions")
        assert offline["state"] == "cached" and offline["sync_complete"]
        assert offline["trading_day"] == "20261207"
        assert offline["items"] == []
        assert store.view("TWO", "positions")["state"] == "live"
    finally:
        store.close()

    empty_status = Status([dict(name=name, kind="mock", enabled=True) for name in NAMES])
    store = SnapshotStore(db, empty_status, QUIET)
    try:
        wait_for(lambda: store.health == "ready")
        assert store.view("ONE", "accounts")["state"] == "cached"
        assert store.view("ONE", "positions")["items"] == []
        assert store.view("TWO", "positions")["items"] == [row("TWO", 7)]
        empty_status.connecting("ONE")
        empty_status.update("ONE", network=True, authenticated=True)
        assert store.view("ONE", "accounts")["state"] == "cached"
        assert publish(store, "ONE", "positions", [row("ONE", 2)])
        empty_status.update("ONE", positions_initialized=True)
        assert store.view("ONE", "positions")["state"] == "live"
        assert store.view("ONE", "accounts")["state"] == "cached"
    finally:
        store.close()


def test_sqlite_atomic_updates_and_write_failure_keep_saved_image(tmp_path):
    db = tmp_path / "snapshots.sqlite3"
    status = status_for_test()
    store = SnapshotStore(db, status, QUIET)
    try:
        assert publish(store, "ONE", "positions", [row("ONE")])
        wait_for(lambda: store.view("ONE", "positions")["snapshot_at"] is not None)
        with sqlite3.connect(db) as reader:
            for number in range(2, 20):
                assert publish(store, "ONE", "positions", [row("ONE", number)])
                count, payload = reader.execute("SELECT row_count,payload FROM snapshot").fetchone()
                assert count == len(json.loads(payload)) == 1
            wait_for(lambda: store.view("ONE", "positions")["snapshot_at"] is not None)
            reader.execute("CREATE TRIGGER fail_snapshot BEFORE INSERT ON snapshot BEGIN SELECT RAISE(ABORT, 'test'); END")
        assert publish(store, "ONE", "positions", [])
        wait_for(lambda: store.health == "write_failed")
        status.disconnected("ONE")
        assert store.view("ONE", "positions")["items"] == [row("ONE", 19)]
    finally:
        store.close()


def test_corrupt_database_does_not_disable_live_data(tmp_path):
    db = tmp_path / "snapshots.sqlite3"
    db.write_bytes(b"bad database")
    store = SnapshotStore(db, status_for_test(), QUIET)
    try:
        wait_for(lambda: store.health == "unavailable")
        assert store.view("ONE", "positions")["state"] == "unavailable"
        assert publish(store, "ONE", "positions", [row("ONE")])
        assert store.view("ONE", "positions")["state"] == "live"
        assert store.view("ONE", "positions")["snapshot_at"] is None
    finally:
        store.close()
    assert db.read_bytes() == b"bad database"


def test_restart_uses_snapshot_in_rpc_without_rebuilding_live_oms(tmp_path):
    cfg = configuration(tmp_path, count=1)
    name = cfg["gateways"][0]["name"]
    runtime = Runtime(cfg)
    try:
        wait_for(lambda: runtime.snapshots.view(name, "positions")["snapshot_at"] is not None)
        assert runtime.rpc.get_gateway_snapshot(name)["account_positions"]["positions"]["state"] == "live"
    finally:
        runtime.close()
    cfg["gateways"][0]["auto_connect"] = False
    runtime = Runtime(cfg)
    try:
        wait_for(lambda: runtime.snapshots.health == "ready")
        snapshot = runtime.rpc.get_gateway_snapshot(name)
        assert snapshot["positions"] == []
        assert snapshot["account_positions"]["positions"]["state"] == "cached"
        assert len(snapshot["account_positions"]["positions"]["items"]) == 1
        assert runtime.main.get_all_accounts() == []
        assert not runtime.policy.allow_trading
    finally:
        runtime.close()


def test_ctp_matches_request_and_only_accepts_successful_final_fragment(tmp_path, monkeypatch):
    import pytest
    pytest.importorskip("vnpy_ctp")
    from vnpy_ctp.gateway.ctp_gateway import CtpTdApi

    monkeypatch.setattr(CtpTdApi, "reqQryInvestorPosition", lambda *args: 0)
    runtime = Runtime(configuration(tmp_path, native=(0,)))
    try:
        name = "CTP_LIVE"
        api = runtime.main.gateways[name].td_api
        runtime.status.update(name, network=True, authenticated=True)
        api.gateway.contracts["c2701"] = object()
        api.login_status = api.contract_inited = True
        api.query_position()
        api.onRspQryInvestorPosition({}, {"ErrorID": 0}, 1, False)
        assert runtime.snapshots.view(name, "positions")["state"] == "unavailable"
        api.query_position()
        api.onRspQryInvestorPosition({}, {"ErrorID": 0}, 1, True)
        assert runtime.snapshots.view(name, "positions")["state"] == "unavailable"
        api.onRspQryInvestorPosition({}, {"ErrorID": 0}, 2, True)
        wait_for(lambda: runtime.snapshots.view(name, "positions")["snapshot_at"] is not None)
        api.query_position()
        api.onRspQryInvestorPosition({}, {"ErrorID": 4}, 3, False)
        api.onRspQryInvestorPosition({}, {"ErrorID": 0}, 3, True)
        assert runtime.snapshots.view(name, "positions")["state"] == "cached"
    finally:
        runtime.close()


def test_portfolio_only_current_complete_batches_publish(tmp_path, monkeypatch):
    import pytest
    pytest.importorskip("vnpy_binance")
    from vnpy_binance.portfolio_gateway import RestApi

    requested = []

    def queue(self, method, path, *args, **kwargs):
        request = SimpleNamespace(path=path, callback=kwargs["callback"])
        requested.append(request)
        return request

    monkeypatch.setattr(RestApi, "add_request", queue)
    cfg = configuration(tmp_path, native=(2,))
    cfg["gateways"][0].update(name="PORTFOLIO", kind="binance_portfolio")
    runtime = Runtime(cfg)
    try:
        rest = runtime.main.gateways["PORTFOLIO"].rest_api
        rest.query_account()
        rest.query_account()
        rest.query_position()
        assert len(requested) == 6
        payload = dict(accountEquity=20, totalAvailableBalance=12, actualEquity=20,
                       accountInitialMargin=1, accountMaintMargin=1, accountStatus="NORMAL")
        requested[2].callback(payload, requested[2])
        requested[0].callback(dict(payload, totalAvailableBalance=1), requested[0])
        requested[5].callback([], requested[5])
        assert not runtime.status.snapshot()["PORTFOLIO"]["positions_initialized"]
        requested[4].callback([], requested[4])
        wait_for(lambda: all(runtime.snapshots.view("PORTFOLIO", table)["snapshot_at"]
                             for table in ("accounts", "positions")))
        account = runtime.snapshots.view("PORTFOLIO", "accounts")
        assert account["items"][0]["available"] == 12
        assert runtime.snapshots.view("PORTFOLIO", "positions")["items"] == []
    finally:
        runtime.close()


def test_ib_refresh_confirms_unchanged_account_only_after_a_complete_download(tmp_path, monkeypatch):
    from unittest.mock import Mock, call

    from vnpy.event import EVENT_TIMER, Event

    import pytest
    session = pytest.importorskip("vnpy_ib.session")

    clock = [0]
    monkeypatch.setattr(session, "monotonic", lambda: clock[0])
    cfg = configuration(tmp_path, native=(3,))
    runtime = Runtime(cfg)
    try:
        gateway = runtime.main.gateways["IB_LIVE"]
        api = gateway.api
        api.account = gateway.source_account = "TEST123"
        for method in ("reqAllOpenOrders", "reqExecutions", "reqCompletedOrders"):
            monkeypatch.setattr(api.client, method, lambda *args: None)
        subscribe = Mock()
        monkeypatch.setattr(api.client, "reqAccountUpdates", subscribe)
        api.status = True
        refresh = next(handler for handler in gateway.event_engine._handlers[EVENT_TIMER]
                       if handler == gateway.ib_orders.refresh)
        def account_view():
            return runtime.snapshots.view("IB_LIVE", "accounts")
        api.managedAccounts(api.account)
        api.nextValidId(1)
        subscribe.assert_called_once_with(True, api.account)
        subscribe.reset_mock()
        api.updateAccountValue("NetLiquidation", "100", "USD", api.account)
        api.accountDownloadEnd("OTHER")
        assert runtime.snapshots.view("IB_LIVE", "accounts")["state"] == "unavailable"
        api.accountDownloadEnd(api.account)
        wait_for(lambda: runtime.snapshots.view("IB_LIVE", "accounts")["snapshot_at"])
        assert runtime.snapshots.view("IB_LIVE", "accounts")["record_count"] == 1
        assert runtime.snapshots.view("IB_LIVE", "positions")["record_count"] == 0
        first = account_view()
        clock[0] = 119
        refresh(Event(EVENT_TIMER))
        subscribe.assert_not_called()
        clock[0] = 120
        refresh(Event(EVENT_TIMER))
        refresh(Event(EVENT_TIMER))
        assert subscribe.call_args_list == [call(False, api.account), call(True, api.account)]
        api.updateAccountValue("NetLiquidation", "100", "USD", api.account)
        api.accountDownloadEnd("OTHER")
        assert account_view()["state"] == "live"
        assert account_view()["confirmed_at"] == first["confirmed_at"]
        api.accountDownloadEnd(api.account)
        renewed = account_view()
        assert renewed["state"] == "live"
        assert renewed["confirmed_at"] > first["confirmed_at"]
        assert renewed["data_at"] == first["data_at"]
        clock[0] = 240
        refresh(Event(EVENT_TIMER))
        api.updateAccountValue("accountReady", "false", "", api.account)
        api.updateAccountValue("NetLiquidation", "100", "USD", api.account)
        api.accountDownloadEnd(api.account)
        assert account_view()["state"] == "cached"
        assert account_view()["confirmed_at"] == first["confirmed_at"]
    finally:
        runtime.close()
