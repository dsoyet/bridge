"""vn.py snapshots and event stream, with a separate one-shot execution socket."""

import json
import logging
import socket
import signal
from decimal import Decimal
from threading import Thread, Event, RLock
from time import monotonic
from uuid import uuid4

import zmq
from .config import check_address, read

# vnpy.rpc.common installs SIG_DFL at import time. Preserve the embedding strategy's handler.
_handler = signal.getsignal(signal.SIGINT)
from vnpy.rpc import RpcClient  # noqa: E402
from vnpy.rpc.client import RemoteException  # noqa: E402

if signal.getsignal(signal.SIGINT) != _handler:
    signal.signal(signal.SIGINT, _handler)


class Client:
    def __init__(self, instance, config="config.toml", *, on_event=None, on_snapshot=None):
        self.name = instance
        self.cfg = (config if isinstance(config, dict) else read(config))["clients"][instance]
        self.timeout = self.cfg.get("timeout_ms", 5000)
        if type(self.timeout) is not int or not 100 <= self.timeout <= 60000:
            raise ValueError("Invalid timeout")
        for key in ("rep", "pub"):
            if not self.cfg[key].startswith("tcp://"):
                raise ValueError("TCP endpoint required")
            host, port = self.cfg[key].removeprefix("tcp://").split(":")
            check_address(host, int(port))
        self.on_event = on_event
        self.on_snapshot = on_snapshot
        self.leases = {}
        self.lock = RLock()
        self.stop = Event()
        self.rpc = self.thread = None

    def __enter__(self):
        return self.connect()

    def __exit__(self, *args):
        self.close()

    def connect(self):
        if self.rpc:
            return self
        self.stop.clear()
        self.rpc = RpcClient()
        # Discard late replies after a timeout. Only queries use this socket.
        req = self.rpc._socket_req
        req.setsockopt(zmq.REQ_RELAXED, 1)
        req.setsockopt(zmq.REQ_CORRELATE, 1)
        req.connect(self.cfg["rep"])
        try:
            self.instance = self.status()["instance_id"]
            if self.on_event or self.on_snapshot:
                self.rpc.subscribe_topic("")
                self.rpc._socket_sub.connect(self.cfg["pub"])
                self._sync()
                self._start_events()
            return self
        except BaseException:
            self.close()
            raise

    def _start_events(self):
        if not self.thread:
            self.thread = Thread(target=self._run, name="bridge-events")
            self.thread.start()

    def close(self):
        self.stop.set()
        if self.thread:
            self.thread.join()
            self.thread = None
        if self.rpc:
            for key in list(self.leases):
                try:
                    self.unsubscribe(*key)
                except (RemoteException, zmq.ZMQError):
                    break
            self.leases.clear()
            self.rpc._context.destroy(linger=0)
            self.rpc = None

    def _read(self, method, *args):
        if not self.rpc:
            raise ConnectionError("Client is closed")
        return getattr(self.rpc, method)(*args, timeout=self.timeout)

    def status(self):
        value = self._read("get_server_status")
        if value["name"] != self.name:
            raise ConnectionError("Wrong bridge instance")
        return value

    def gateways(self):
        return self.status()["gateways"]

    def capabilities(self, gateway):
        return self._read("get_gateway_capabilities", gateway)

    def snapshot(self, gateway):
        return self._read("get_gateway_snapshot", gateway)

    def _rows(self, table, gateway):
        gateways = [gateway] if gateway else [k for k, v in self.gateways().items() if v["enabled"]]
        rows = []
        for name in gateways:
            snap = self.snapshot(name)
            status = snap["status"]
            if table in ("accounts", "positions"):
                view = snap["account_positions"][table]
                if view["state"] != "live":
                    raise RuntimeError(f"{name} {table}: {view['state']}")
            elif table != "contracts":
                flag = "trades_initialized" if table == "trades" else "orders_initialized"
                if status["state"] != "READY" or (not status[flag] and not snap[table]):
                    raise RuntimeError(f"{name} {table}: incomplete, check snapshot")
            if table in ("accounts", "positions"):
                field = "vt_accountid" if table == "accounts" else "vt_positionid"
                by_id = {getattr(item, field): item for item in snap[table]}
                if any(record[field] not in by_id for record in view["items"]):
                    raise RuntimeError(f"{name} {table}: incomplete OMS snapshot")
                rows.extend(by_id[record[field]] for record in view["items"])
            else:
                rows.extend(snap[table])
        return rows

    def get_wallet_balances(self, gateway, quote_asset="USDT"):
        return self._read("get_wallet_balances", gateway, quote_asset)

    def get_accounts(self, gateway=None):
        return self._rows("accounts", gateway)

    def get_positions(self, gateway=None):
        return self._rows("positions", gateway)

    def get_orders(self, gateway=None, *, active=False):
        return self._rows("active_orders" if active else "orders", gateway)

    def get_trades(self, gateway=None):
        return self._rows("trades", gateway)

    def get_contracts(self, gateway=None):
        return self._rows("contracts", gateway)

    def resolve_contract(self, gateway, symbol):
        return self._read("resolve_contract", gateway, symbol)

    def quote(self, gateway, symbol, stale_after=60):
        return self._read("get_market_data_state", gateway, symbol, stale_after)

    def history(self, gateway, request):
        return self._read("query_history", request, gateway)

    def trade_history_status(self, gateway, symbol=None):
        return self._read("get_trade_history_status", gateway, symbol)

    def track_trade_history(self, gateway, symbol):
        return self._read("track_trade_history", gateway, symbol)

    def commission(self, gateway, symbol):
        return self._read("get_commission_rate", gateway, symbol)

    def income_capability(self, gateway):
        return self._read("get_income_capability", gateway)

    def income(self, gateway, **filters):
        return self._read("get_income_history", gateway, filters)

    def subscribe(self, gateway, symbol):
        key = gateway, symbol
        with self.lock:
            if key not in self.leases:
                if not self.resolve_contract(gateway, symbol):
                    raise ValueError("Contract unavailable")
                self._acquire(key)
            self._start_events()
            return self.leases[key][0]

    def _acquire(self, key):
        result = self._read("acquire_market_data", *key, False)
        self.leases[key] = (result["lease_id"], monotonic() + result["idle_seconds"] / 2, result["idle_seconds"])

    def unsubscribe(self, gateway, symbol):
        with self.lock:
            lease = self.leases.pop((gateway, symbol), None)
            if lease:
                return self._read("release_market_data", lease[0])

    def _sync(self):
        # The SUB path may reconnect later than REQ. Establish a barrier before snapshots.
        sub = self.rpc._socket_sub
        nonce = uuid4().hex
        for _ in range(5):
            self._read("pub_probe", nonce)
            end = monotonic() + 0.3
            while monotonic() < end and sub.poll(100):
                event = self._receive()
                if getattr(event, "type", None) == "eCentralProbe" and event.data == nonce:
                    self.sequence = event.central_sequence
                    if self.instance != event.central_instance:
                        with self.lock:
                            for key, (lease, _, ttl) in list(self.leases.items()):
                                self.leases[key] = (lease, 0, ttl)
                    self.instance = event.central_instance
                    self.cursors = {}
                    for name, row in self.gateways().items():
                        if row["enabled"]:
                            snap = self.snapshot(name)
                            if snap["instance_id"] != self.instance:
                                raise ConnectionError("Generation changed")
                            self.cursors[name] = snap["sequence"]
                            if self.on_snapshot:
                                self.on_snapshot(name, snap)
                    return
        raise ConnectionError("Subscription unavailable")

    def _receive(self):
        import pickle
        from vnpy.rpc.common import HEARTBEAT_TOPIC

        topic, data = self.rpc._socket_sub.recv_multipart()
        if topic.decode() != HEARTBEAT_TOPIC:
            return pickle.loads(data)

    def _run(self):
        sub = self.rpc._socket_sub
        events = bool(self.on_event or self.on_snapshot)
        next_check = monotonic() + 1
        resync = False
        while not self.stop.is_set():
            try:
                if events and resync:
                    self._sync()
                    resync = False
                if events and sub.poll(100):
                    event = self._receive()
                    if hasattr(event, "central_sequence"):
                        if event.central_instance != self.instance or event.central_sequence != self.sequence + 1:
                            resync = True
                            continue
                        self.sequence = event.central_sequence
                        name = getattr(event.data, "gateway_name", None)
                        if (
                            self.on_event
                            and self.sequence > self.cursors.get(name, 0)
                            and event.type
                            in ("eTick.", "eOrder.", "eTrade.", "eAccount.", "ePosition.", "eContract.")
                        ):
                            self.on_event(event)
                elif not events:
                    self.stop.wait(0.1)
                if events and monotonic() >= next_check:
                    resync = self.status()["instance_id"] != self.instance
                    next_check = monotonic() + 1
                with self.lock:
                    for key, (lease, due, ttl) in list(self.leases.items()):
                        if monotonic() >= due:
                            if self._read("renew_market_data", lease):
                                self.leases[key] = (lease, monotonic() + ttl / 2, ttl)
                            else:
                                self._acquire(key)
            except Exception:
                logging.exception("Bridge stream interrupted")
                resync = True
                self.stop.wait(0.5)

    def _execute(self, method, request_id, gateway, account, payload):
        host, port = self.cfg["execution_host"], self.cfg["execution_port"]
        check_address(host, port)
        self.status()
        request = dict(
            method=method, args=[request_id, gateway, dict(payload, account=account)], instance=self.name
        )
        data = (json.dumps(request, allow_nan=False) + "\n").encode()
        try:
            with socket.create_connection((host, port), timeout=self.timeout / 1000) as sock:
                sock.sendall(data)
                with sock.makefile("rb") as stream:
                    result = json.loads(stream.readline(65536))
                if isinstance(result, dict) and "state" in result:
                    return dict(result, request_id=request_id)
        except (OSError, ValueError):
            pass
        return dict(state="UNKNOWN", request_id=request_id)

    def submit(self, gateway, account, request, *, request_id, time_in_force, post_only=False, reduce_only=False):
        return self._execute(
            "send_order",
            request_id,
            gateway,
            account,
            dict(
                vt_symbol=request.vt_symbol,
                direction=request.direction.name,
                offset=request.offset.name,
                order_type=request.type.name,
                volume=format(Decimal(str(request.volume)), "f"),
                price=None
                if request.price is None or (request.type.name == "MARKET" and request.price == 0)
                else format(Decimal(str(request.price)), "f"),
                time_in_force=time_in_force,
                post_only=post_only,
                reduce_only=reduce_only,
            ),
        )

    def cancel(self, gateway, account, vt_orderid, *, request_id):
        return self._execute("cancel_order", request_id, gateway, account, dict(vt_orderid=vt_orderid))

    def operation(self, gateway, account, request_id):
        return self._execute("get_trading_operation", request_id, gateway, account, {})
