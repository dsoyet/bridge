import json
import os
import signal
import subprocess
import sys
from uuid import uuid4

import pytest
from vnpy.trader.constant import Direction, Exchange, Offset, OrderType
from vnpy.trader.object import OrderRequest
from vnpy.rpc.client import RemoteException
from bridge import Client
from bridge.service import Runtime
from conftest import configuration, ports, wait_for

G = "CTP_LIVE"
SYMBOL = "TEST.LOCAL"


def server(tmp_path, *, trading=True, fill=True, count=1, name="test"):
    cfg = configuration(tmp_path, count)
    host = "127.0.0.1"
    port = int(ports()[0].split(":")[-1])
    cfg.update(name=name, allow_trading=trading, execution=dict(host=host, port=port, source=host))
    for entry in cfg["gateways"]:
        entry["setting"] = dict(symbol="TEST", fill=fill)
    client = dict(clients={name: dict(cfg["rpc"], execution_host=host, execution_port=port, timeout_ms=2000)})
    return cfg, client


def start(cfg):
    run = Runtime(cfg)
    try:
        wait_for(
            lambda: all(run.snapshots.view(g["name"], "positions")["state"] == "live" for g in cfg["gateways"])
        )
        return run
    except BaseException:
        run.close()
        raise


def order():
    return OrderRequest("TEST", Exchange.LOCAL, Direction.LONG, OrderType.LIMIT, 1, 100, Offset.OPEN)


def test_submit_cancel_and_replay(tmp_path):
    cfg, client = server(tmp_path, fill=False)
    run = start(cfg)
    key = uuid4().hex
    try:
        with Client("test", client) as c:
            assert c.capabilities(G)["trading_account"] == "USD"
            with pytest.raises(RemoteException, match="KeyError"):
                c.rpc.send_order(order(), G, timeout=1000)
            assert c.submit(G, "bad", order(), request_id=key, time_in_force="DAY")["state"] == "REJECTED"
            result = c.submit(G, "USD", order(), request_id=key, time_in_force="DAY")
            oid = result["vt_orderid"]
            wait_for(lambda: c.operation(G, "USD", key)["state"] == "ACCEPTED")
            assert c.get_orders(G, active=True)[0].vt_orderid == oid
            assert c.submit(G, "USD", order(), request_id=key, time_in_force="DAY")["vt_orderid"] == oid
            cancel = uuid4().hex
            c.cancel(G, "USD", oid, request_id=cancel)
            wait_for(lambda: c.operation(G, "USD", cancel)["state"] == "CANCELLED")
            assert c.cancel(G, "USD", oid, request_id=cancel)["state"] == "CANCELLED"
            assert not c.get_orders(G, active=True)
            gate = run.main.gateways[G]
            assert len(gate.requests) == len(gate.cancels) == 1
            ids = {
                c.submit(G, "USD", order(), request_id=f"{n:032x}", time_in_force="DAY")["vt_orderid"]
                for n in (1, 2)
            }
            assert len(ids) == 2
    finally:
        run.close()


def test_overlap_events_new_generation_and_history(tmp_path):
    cfg, client = server(tmp_path, count=2)
    events = []
    snapshots = []
    run = start(cfg)
    key = uuid4().hex
    try:
        with Client("test", client, on_event=events.append, on_snapshot=lambda n, s: snapshots.append(s)) as c:
            assert len(c.get_positions()) == len(c.get_accounts()) == 2
            assert {item.gateway_name for item in c.get_contracts()} == set(c.gateways())
            assert c.resolve_contract(G, SYMBOL).gateway_name == G
            assert run.main.get_contract(SYMBOL) is None
            c.subscribe(G, SYMBOL)
            wait_for(lambda: any(e.type == "eTick." for e in events))
            assert c.quote(G, SYMBOL)["state"] == "live"
            with Client("test", client) as other:
                other.subscribe(G, SYMBOL)
                assert len(run.main.gateways[G].subscriptions) == 1
            assert len(run.main.gateways[G].subscriptions) == 1
            result = c.submit(G, "USD", order(), request_id=key, time_in_force="DAY")
            assert result["state"] in ("PENDING", "FILLED")
            wait_for(lambda: {"eOrder.", "eTrade."} <= {e.type for e in events})
            confirmed = c.operation(G, "USD", key)
            assert confirmed["state"] == "FILLED" and confirmed["execution"]["fills_confirmed"]
            assert len(c.get_trades(G)) == 1
            run.close()
            run = start(cfg)
            wait_for(lambda: any(s["instance_id"] == run.instance_id for s in snapshots), seconds=10)
            wait_for(lambda: c.quote(G, SYMBOL)["state"] == "live")
            assert len(c.get_orders(G)) == len(c.get_trades(G)) == 1
            assert c.submit(G, "USD", order(), request_id=key, time_in_force="DAY")["state"] == "FILLED"
            assert not run.main.gateways[G].requests
            rpc, worker = c.rpc, c.thread
        assert rpc._context.closed and rpc._socket_req.closed and rpc._socket_sub.closed
        assert not worker.is_alive() and not run.market_leases.leases
        assert not run.main.gateways[G].subscriptions
    finally:
        run.close()


def test_two_instances_disabled_and_incomplete(tmp_path):
    a, one = server(tmp_path / "a", trading=False)
    b, two = server(tmp_path / "b", name="other")
    clients = {"clients": one["clients"] | two["clients"]}
    left = start(a)
    try:
        right = start(b)
        try:
            with Client("test", clients) as c, Client("other", clients) as d:
                assert c.instance != d.instance
                assert (
                    c.submit(G, "USD", order(), request_id=uuid4().hex, time_in_force="DAY")["state"] == "REJECTED"
                )
                assert not left.main.gateways[G].requests
                assert not c.capabilities(G)["trading_ready"]
                assert d.capabilities(G)["trading_ready"] and d.gateways()[G]["trading_ready"]
                assert d.get_positions(G)
                right.status.disconnected(G)
                assert not d.capabilities(G)["trading_ready"] and not d.gateways()[G]["trading_ready"]
                assert (
                    d.submit(G, "USD", order(), request_id=uuid4().hex, time_in_force="DAY")["state"] == "REJECTED"
                )
                assert not right.main.gateways[G].requests
                left.status.disconnected(G)
                for query in (c.get_positions, c.get_accounts, c.get_trades):
                    with pytest.raises(RuntimeError):
                        query(G)
        finally:
            right.close()
    finally:
        left.close()


def test_cli_foreground_json_and_signal(tmp_path):
    rep, pub = ports()
    path = tmp_path / "example.toml"
    path.write_text(f"""[clients.test]
rep="{rep}"
pub="{pub}"
[server]
name="test"
runtime="data"
[server.rpc]
rep="{rep}"
pub="{pub}"
[[server.gateways]]
name="SIM"
kind="mock"
enabled=true
auto_connect=true
""")
    command = [sys.executable, "-m", "bridge.cli", "--config", str(path), "--json"]
    windows = os.name == "nt"
    proc = subprocess.Popen(
        command + ["serve"], cwd=tmp_path, creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if windows else 0
    )
    try:

        def ready():
            assert proc.poll() is None
            try:
                with Client("test", {"clients": {"test": dict(rep=rep, pub=pub, timeout_ms=300)}}) as client:
                    return client.snapshot("SIM")["account_positions"]["accounts"]["state"] == "live"
            except RemoteException:
                return False

        wait_for(ready, seconds=15)
        data = subprocess.check_output(command + ["--instance", "test", "accounts"], cwd=tmp_path)
        assert json.loads(data)[0]["accountid"] == "USD"
        proc.send_signal(signal.CTRL_BREAK_EVENT if windows else signal.SIGTERM)
        assert proc.wait(timeout=10) == 0
        from filelock import FileLock
        import zmq

        with FileLock(tmp_path / "data/server.lock", timeout=0), zmq.Context() as ctx:
            with ctx.socket(zmq.REP) as req, ctx.socket(zmq.PUB) as stream:
                req.bind(rep)
                stream.bind(pub)
        assert not (tmp_path / "data/status.json").exists()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def test_lost_reply_never_retries(tmp_path, monkeypatch):
    cfg, client = server(tmp_path)
    run = start(cfg)
    try:
        with Client("test", client) as c:
            import socket

            original = socket.create_connection
            key = uuid4().hex

            class LostReply:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    self.sock.close()

                def sendall(self, data):
                    self.sock = original(("127.0.0.1", cfg["execution"]["port"]))
                    self.sock.sendall(data)

                def makefile(self, mode):
                    self.sock.recv(4096)
                    raise TimeoutError

            with monkeypatch.context() as patch:
                patch.setattr(socket, "create_connection", lambda *args, **kwargs: LostReply())
                result = c.submit(G, "USD", order(), request_id=key, time_in_force="DAY")
                assert result == {"state": "UNKNOWN", "request_id": key}
            wait_for(lambda: c.operation(G, "USD", key)["state"] == "FILLED")
            assert len(run.main.gateways[G].requests) == 1
    finally:
        run.close()


def test_ctp_offset_and_precision(tmp_path):
    gate = pytest.importorskip("vnpy_ctp").CtpGateway
    from types import SimpleNamespace
    from bridge.orders import Orders

    pos = dict(vt_symbol="TEST.SHFE", direction={"name": "LONG"}, volume=8, yd_volume=3, frozen=1)
    runtime = SimpleNamespace(
        root=tmp_path,
        snapshots=SimpleNamespace(view=lambda *_: dict(state="live", items=[pos])),
        contract=lambda *_: SimpleNamespace(gateway_name=G, pricetick=0.5, min_volume=1, max_volume=10),
    )
    req = OrderRequest("TEST", Exchange.SHFE, Direction.SHORT, OrderType.LIMIT, 4, 100, Offset.CLOSETODAY)
    engine = Orders(runtime)
    Orders.validate_futures(engine, req, G, gate)
    req.offset = Offset.CLOSEYESTERDAY
    with pytest.raises(ValueError, match="INSUFFICIENT_POSITION"):
        engine.validate_futures(req, G, gate)
    req.volume = 2
    engine.validate_futures(req, G, gate)
    req.offset = Offset.CLOSE
    with pytest.raises(ValueError, match="EXPLICIT_CLOSE"):
        engine.validate_futures(req, G, gate)
    req.price = 100.1
    with pytest.raises(ValueError, match="PRICE_TICK"):
        engine.validate_futures(req, G, gate)
