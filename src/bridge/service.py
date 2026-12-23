from contextlib import ExitStack
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from time import monotonic
from copy import copy

from filelock import FileLock

from .bootstrap import prepare
from .market_leases import MarketLeases, market_connected
from .safety import Policy, wrap
from .status import Status
from .income import IncomeLedger, TYPES
from .snapshots import SnapshotStore, snapshot_record
from .time_semantics import rpc_record


class SymbolIndex(dict):
    """OMS stores by symbol. Resolve an unqualified lookup only for a unique owner."""

    def __init__(self):
        super().__init__()
        self.owners = {}

    def __setitem__(self, symbol, item):
        self.owners.setdefault(symbol, set()).add(item.gateway_name)
        super().__setitem__((item.gateway_name, symbol), item)

    def get(self, key, default=None):
        if isinstance(key, str):
            owners = self.owners.get(key, ())
            if len(owners) != 1:
                return default
            key = next(iter(owners)), key
        return super().get(key, default)


class Runtime:
    def __init__(self, cfg):
        self.cfg = cfg
        self.root = Path(cfg["runtime"])
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = FileLock(self.root / "server.lock", timeout=0)
        self.lock.acquire()
        self.instance_id = uuid.uuid4().hex
        self.closed = False
        self.connect_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="gateway-connect")
        self.connections = {}
        self.mutex = RLock()
        self.market_receipts = {}
        self.logs = ExitStack()
        self.status = Status(cfg["gateways"])
        self.snapshots = None
        self.income_ledgers = {}
        self.execution = None
        self.policy = Policy(cfg.get("allow_trading", False))
        try:
            prepare(self.root)
            from vnpy.trader.setting import SETTINGS

            log_directory = cfg.get("logging", {}).get("directory")
            SETTINGS["log.file"] = False
            SETTINGS["log.console"] = False
            from vnpy.trader.engine import MainEngine
            from vnpy.trader.event import EVENT_TICK, EVENT_TIMER
            from vnpy.trader.logger import logger

            def redact(record):
                record["message"] = self.policy.redact(record["message"])
                return True

            log_options = dict(
                diagnose=False, backtrace=False, filter=redact, level=cfg.get("logging", {}).get("level", "INFO")
            )
            log_path = (Path(log_directory) if log_directory else self.root) / "server.log"
            self.logs.callback(
                logger.remove, logger.add(str(log_path), rotation="10 MB", retention=5, **log_options)
            )
            if cfg.get("logging", {}).get("console"):
                import sys

                self.logs.callback(logger.remove, logger.add(sys.stdout, **log_options))
            self.status.logger = logger
            snapshot_path = cfg.get("oms_snapshot_path") or self.root / "oms-snapshot.sqlite3"
            self.snapshots = SnapshotStore(snapshot_path, self.status, logger)
            from .rpc import CentralRpcApp
            from .gateways import gateway_class, instrument

            self.main = MainEngine()
            self.main.runtime = self
            self.oms = self.main.get_engine("oms")
            self.oms.contracts = SymbolIndex()
            self.oms.ticks = SymbolIndex()
            self.main.event_engine.register(EVENT_TICK, self.record_market_tick)
            self.market_leases = MarketLeases(self)
            self.main.event_engine.register(EVENT_TIMER, self.market_leases.expire)
            # Enforce at the MainEngine entry as well as Gateway/native calls.
            for method in ("send_quote", "cancel_quote"):
                wrap(self.main, method, self.policy.trading)

            for method in ("send_order", "cancel_order"):
                native = getattr(self.main, method)

                def routed(req, gateway_name, native=native, method=method):
                    self.policy.trading()
                    contract = self.contract(gateway_name, req.vt_symbol)
                    gateway = self.main.gateways[gateway_name]
                    if self.entry(gateway_name)["kind"] == "qmt":
                        if method == "cancel_order":
                            return native(req, gateway_name)
                        if not contract:
                            contract = gateway.resolve_contract(req.vt_symbol)
                    if not contract or contract.gateway_name != gateway_name:
                        raise ValueError("CONTRACT_GATEWAY_MISMATCH")
                    return native(req, gateway_name)

                routed.__name__ = method
                setattr(self.main, method, routed)
            for entry in cfg["gateways"]:
                if not entry.get("enabled"):
                    continue
                if "logical_name" in entry:
                    self.status.update(entry["name"], logical_name=entry["logical_name"])
                gateway = self.main.add_gateway(gateway_class(entry["kind"]), entry["name"])
                if entry["kind"] == "ib":
                    gateway.api.data_filepath = str(self.root / ".vntrader" / "ib_contract_data.db")
                instrument(
                    gateway,
                    entry["kind"],
                    self.status,
                    self.policy,
                    lambda item, name=entry["name"]: item.gateway_name == name,
                    self.position_complete,
                    snapshots=self.snapshots,
                )
                if entry["kind"] in {"binance_portfolio", "binance_spot"}:
                    credential = entry.get("setting", {})
                    api_key = credential.get("API Key")
                    if isinstance(api_key, str) and api_key:

                        def income_online(name=entry["name"], rest=gateway.rest_api):
                            _, row = self.status.snapshot_evidence(name)
                            return (
                                rest.active
                                and row["authenticated"]
                                and row["network"]
                                and row["state"]
                                in {
                                    "READY",
                                    "AUTHENTICATED_INITIALIZING",
                                }
                            )

                        if entry["kind"] == "binance_portfolio":
                            ledgers = [
                                IncomeLedger(
                                    snapshot_path,
                                    entry["name"],
                                    api_key,
                                    gateway.portfolio.income_page,
                                    income_online,
                                    logger,
                                    cfg,
                                    types=(*TYPES, "REBATE", "INTEREST_EXPENSE", "OTHER"),
                                )
                            ]
                        elif credential.get("Server") == "REAL":
                            from vnpy_binance.binance_income import spot_sources

                            history = cfg.get("income_history", {})
                            interval = max(300, history.get("interval_seconds", 60))
                            spot_cfg = cfg | {"income_history": history | {"interval_seconds": interval}}
                            ledgers = [
                                IncomeLedger(snapshot_path, entry["name"], api_key, online=income_online,
                                             log=logger, cfg=spot_cfg, **source)
                                for source in spot_sources(gateway.rest_api)
                            ]
                        else:
                            ledgers = []
                        self.income_ledgers[entry["name"]] = ledgers
                        for ledger in ledgers:
                            ledger.thread.start()
            self.main.event_engine.register("eCentralPositionsEnd", self.on_positions_end)
            self.rpc = self.main.add_app(CentralRpcApp)
            if not self.rpc.start(cfg["rpc"]["rep"], cfg["rpc"]["pub"]):
                raise RuntimeError("RPC_BIND_FAILED")
            if "execution" in cfg:
                from .execution import ExecutionListener

                self.execution = ExecutionListener(self, cfg["execution"])
            for entry in cfg["gateways"]:
                if (
                    entry.get("enabled")
                    and entry.get("auto_connect")
                    and (cfg.get("allow_connections") or entry["kind"] == "mock")
                ):
                    self.connect_gateway(entry["name"])
        except BaseException:
            if self.execution is not None:
                self.execution.close()
            self.close_income_ledgers()
            if hasattr(self, "main"):
                self.main.close()
            self.connect_pool.shutdown(wait=False, cancel_futures=True)
            if self.snapshots is not None:
                self.snapshots.close()
            self.logs.close()
            self.lock.release()
            raise

    def contract(self, name, vt_symbol):
        return self.oms.contracts.get((name, vt_symbol))

    def record_market_tick(self, event):
        tick = event.data
        if not getattr(tick, "_market_quote_update", True):
            return
        key = tick.gateway_name, tick.vt_symbol
        observed = getattr(tick, "_market_observed", None) or (datetime.now(timezone.utc), monotonic())
        generation, _ = self.status.snapshot_evidence(tick.gateway_name)
        with self.mutex:
            requested = self.market_leases.upstream.get(key)
            previous = self.market_receipts.get(key)
            if requested and observed[1] >= requested[1] and (not previous or observed[1] >= previous[1]):
                self.market_receipts[key] = (*observed, tick, generation)

    def market_data_state(self, gateway_name, vt_symbol, stale_after_seconds):
        generation, row = self.status.snapshot_evidence(gateway_name)
        with self.mutex:
            key = (gateway_name, vt_symbol)
            subscribed = self.market_leases.upstream.get(key)
            received = self.market_receipts.get(key)
        if received and received[3] != generation:
            received = None
        tick = received[2] if received else self.oms.ticks.get((gateway_name, vt_symbol))
        if tick is not None and tick.gateway_name != gateway_name:
            tick = None
            received = None
        age = max(0.0, monotonic() - received[1]) if received else None
        if (
            row["kind"] in {"qmt", "binance_portfolio"}
            and tick is not None
            and tick.datetime is not None
            and tick.datetime.utcoffset() is not None
            and age is not None
        ):
            # A recently received quote can still carry an old exchange event time.
            age = max(age, (datetime.now(timezone.utc) - tick.datetime).total_seconds())
        gateway = self.main.gateways.get(gateway_name)
        can_release = callable(getattr(gateway, "unsubscribe", None))
        if (
            not row["network"]
            or not market_connected(row, vt_symbol)
            or row["state"] in {"DISABLED", "DISCONNECTED", "STOPPED"}
        ):
            state = "disconnected"
        elif tick is None or received is None or not (tick.last_price or (tick.bid_price_1 and tick.ask_price_1)):
            state = "awaiting_first_tick" if subscribed else "not_subscribed"
        else:
            state = "stale" if age is None or age >= stale_after_seconds else "live"
        return {
            "state": state,
            "connection": row["state"],
            "gateway": gateway_name,
            "vt_symbol": vt_symbol,
            "requested_at": subscribed[0].isoformat() if subscribed else None,
            "received_at": received[0].isoformat() if received else None,
            "quote_source": getattr(tick, "_market_quote_source", None) if received else None,
            "age_seconds": age,
            "queried_at": datetime.now(timezone.utc).isoformat(),
            "stale_after_seconds": stale_after_seconds,
            "unsubscribe_supported": can_release,
            "unsubscribe_reason": None if can_release else "NO_GATEWAY_LEVEL_UNSUBSCRIBE_RPC",
            "tick": rpc_record(tick),
        }

    def position_complete(self, name, seen):
        from vnpy.event import Event

        self.main.event_engine.put(Event("eCentralPositionsEnd", (name, set(seen))))

    def on_positions_end(self, event):
        from vnpy.event import Event
        from vnpy.trader.event import EVENT_POSITION

        name, seen = event.data
        oms = self.main.get_engine("oms")
        for position in list(oms.positions.values()):
            if position.gateway_name != name or position.vt_positionid in seen or not position.volume:
                continue
            zero = copy(position)
            zero.volume = zero.frozen = zero.yd_volume = zero.pnl = 0
            # Update the native cache at this EventEngine barrier, then emit the
            # native zero-position event for clients and native offset converters.
            oms.process_position_event(Event(EVENT_POSITION, zero))
            self.main.gateways[name].on_position(zero)

    def entry(self, name):
        return next(g for g in self.cfg["gateways"] if g["name"] == name)

    def connect_gateway(self, gateway_name):
        with self.mutex:
            if not self.cfg.get("allow_connections") and self.entry(gateway_name)["kind"] != "mock":
                raise PermissionError("CONNECTIONS_DISABLED_FOR_OFFLINE_DEVELOPMENT")
            if self.closed:
                raise RuntimeError("SERVER_STOPPING")
            entry = self.entry(gateway_name)
            if not entry.get("enabled"):
                raise ValueError("GATEWAY_DISABLED")
            active = self.connections.get(gateway_name)
            if active and not active.done():
                return
            row = self.status.snapshot()[gateway_name]
            if row["state"] == "READY":
                return
            if entry["kind"].startswith("binance") and self.main.gateways[gateway_name].rest_api.active:
                return
            self.status.connecting(gateway_name)
            self.connections[gateway_name] = self.connect_pool.submit(self._connect, entry)

    def _connect(self, entry):
        name = entry["name"]
        try:
            setting = dict(entry.get("setting", {}))
            self.policy.remember(setting)
            if entry["kind"] == "qmt":
                setting["enable_trading"] = self.policy.allow_trading
            self.main.gateways[name].source_account = (
                setting.get("用户名")
                if entry["kind"] == "ctp"
                else setting.get("交易账户")
                if entry["kind"] == "ib"
                else None
            )
            if entry["kind"] == "ib":
                import socket

                if not setting.get("交易账户"):
                    raise ValueError("IB_ACCOUNT_REQUIRED")
                with socket.create_connection((setting["TWS地址"], int(setting["TWS端口"])), timeout=3):
                    pass
            if self.closed:
                return
            gate = self.main.gateways[name]
            if entry["kind"] in ("ctp", "binance_spot", "mock") and not hasattr(gate, "execution_view"):
                from .executions import attach_history

                attach_history(gate, self.snapshots.path, setting, entry["kind"], self.main)
            self.main.connect(setting, name)
            if entry["kind"] == "mock":
                self.status.update(
                    name,
                    network=True,
                    market_data_connected=True,
                    authenticated=True,
                    account_initialized=True,
                    positions_initialized=True,
                    orders_initialized=True,
                    trades_initialized=True,
                )

                def complete_mock():
                    for table in ("accounts", "positions"):
                        token = self.snapshots.begin(name, table)
                        records = [
                            snapshot_record(row, table)
                            for row in getattr(self.main, "get_all_" + table)()
                            if row.gateway_name == name
                        ]
                        self.snapshots.complete(name, table, token, records)

                self.rpc.read_on_event_thread(complete_mock)
        except Exception as exc:
            # Do not include third-party exception text, settings or signed URLs.
            code = "IB_ACCOUNT_REQUIRED" if str(exc) == "IB_ACCOUNT_REQUIRED" else type(exc).__name__
            self.status.update(name, state="WAITING_MANUAL", error_code=code)
            self.main.write_log(f"Gateway connection incomplete: {name}; {code}", "Central")

    def snapshot(self):
        from .trading_accounts import trading_account, trading_ready

        rows = self.status.snapshot()
        for name, row in rows.items():
            gate = self.main.gateways.get(name)
            if gate is not None and row["authenticated"]:
                row["trading_account"] = trading_account(gate, row["kind"])
            if row["kind"] == "binance_portfolio" and gate is not None:
                from .portfolio import trade_history_status
                history, synced = trade_history_status(gate.portfolio)
                initialized = bool(history) and all(item["synchronized"] for item in history.values())
                count = sum(item["available_count"] for item in history.values())
                if initialized:
                    history_state = "synchronized" if count else "synchronized_empty"
                elif synced or count:
                    history_state = "partial"
                elif any(item["error"] for item in history.values()):
                    history_state = "failed"
                else:
                    history_state = "not_synchronized"
                row.update(
                    trading_enabled=self.policy.allow_trading,
                    uncertain_order_count=len(gate.portfolio.uncertain),
                    trade_history_scope="tracked_um_symbols; initial_24h_then_persisted_cursor",
                    trade_history_synced_symbols=synced,
                    trade_history=history,
                    trade_history_state=history_state,
                    trades_initialized=initialized,
                )
            row["trading_ready"] = trading_ready(self, name, row, row.get("trading_account"))
        return dict(
            name=self.cfg["name"],
            instance_id=self.instance_id,
            pid=os.getpid(),
            readonly=not self.policy.allow_trading,
            gateways=rows,
            rpc=self.cfg["rpc"],
            stopping=self.closed,
            recorded_at=datetime.now(timezone.utc).isoformat(),
            rpc_active=bool(hasattr(self, "rpc") and self.rpc.server.is_active()),
            oms_snapshots=self.snapshots.diagnostics() if self.snapshots is not None else None,
        )

    def close(self):
        if self.closed:
            return
        self.closed = True
        if self.execution is not None:
            self.execution.close()
        self.close_income_ledgers()
        # Stop ingress first, then wait for finite connection jobs before closing gateways.
        self.rpc.close()
        self.connect_pool.shutdown(wait=True, cancel_futures=True)
        for lease in list(self.market_leases.leases):
            self.market_leases.release(lease)
        self.main.close()
        for name in self.status.rows:
            if self.status.rows[name]["enabled"]:
                self.status.update(name, state="STOPPED", network=False, authenticated=False)
        self.snapshots.close()
        self.logs.close()
        self.lock.release()

    def close_income_ledgers(self):
        ledgers = [ledger for group in self.income_ledgers.values() for ledger in group]
        for ledger in ledgers:
            ledger.stopped.set()
            ledger.wake.set()
        for ledger in ledgers:
            ledger.close()
