"""Official RpcService extension; snapshots run on the existing EventEngine."""

import re
import sqlite3
from datetime import datetime, timezone
from copy import copy, deepcopy
from concurrent.futures import Future
from math import isfinite
from tzlocal import get_localzone

from vnpy.event import Event
from vnpy_rpcservice.rpc_service import RpcServiceApp
from vnpy_rpcservice.rpc_service.engine import RpcEngine
from vnpy.trader.event import EVENT_TIMER
from vnpy.trader.gateway import BaseGateway

from .time_semantics import rpc_record
from .income import MARKET, TYPES, query_ledgers, query_parameters

CONTROL_EVENT = "eCentralRead"
TABLES = (
    "ticks",
    "contracts",
    "accounts",
    "positions",
    "orders",
    "trades",
    "active_orders",
)


class CentralRpcEngine(RpcEngine):
    def start(self, rep_address, pub_address):
        configured = self.main_engine.runtime.cfg["rpc"]
        if (rep_address, pub_address) != (configured["rep"], configured["pub"]):
            self.write_log("RPC address change requires server config and restart")
            return False
        return super().start(rep_address, pub_address)

    def init_server(self):
        from vnpy.rpc import RpcServer

        self.server = RpcServer()
        self.sequence = 0
        self.local_zone = get_localzone()
        self.event_engine.register(CONTROL_EVENT, self.on_read)

        def register_table(name):
            def read():
                return self.read_on_event_thread(
                    lambda: deepcopy([rpc_record(item) for item in self.table_rows(name)])
                )

            read.__name__ = "get_all_" + name
            self.server.register(read)

        def register_record(name):
            getter = getattr(self.main_engine, name)

            def read_record(*args, **kwargs):
                return self.read_on_event_thread(lambda: rpc_record(getter(*args, **kwargs)))

            read_record.__name__ = name
            self.server.register(read_record)

        for name in TABLES:
            register_table(name)
        for name in ("get_tick", "get_order", "get_trade", "get_position", "get_account", "get_contract"):
            register_record(name)
        self.server.register(self.get_gateway_snapshot)
        self.server.register(self.resolve_contract)
        self.server.register(self.get_commission_rate)
        self.server.register(self.get_server_status)
        self.server.register(self.get_income_capability)
        self.server.register(self.get_income_history)
        self.server.register(self.get_wallet_balances)
        self.server.register(self.get_market_data_state)
        self.server.register(self.acquire_market_data)
        self.server.register(self.renew_market_data)
        self.server.register(self.release_market_data)
        self.server.register(self.query_history)
        self.server.register(self.get_trade_history_status)
        self.server.register(self.get_gateway_capabilities)
        self.server.register(self.track_trade_history)
        self.server.register(self.pub_probe)

    def load_setting(self):
        # The shared server config is authoritative; never inherit wildcard defaults.
        self.rep_address = self.main_engine.runtime.cfg["rpc"]["rep"]
        self.pub_address = self.main_engine.runtime.cfg["rpc"]["pub"]

    def read_on_event_thread(self, callback):
        future = Future()
        self.event_engine.put(Event(CONTROL_EVENT, (callback, future)))
        return future.result(timeout=5)

    def on_read(self, event):
        callback, future = event.data
        try:
            future.set_result(callback())
        except (ValueError, RuntimeError, NotImplementedError) as exc:
            if str(exc) in {
                "CONTRACT_NOT_AVAILABLE",
                "MARKET_DISCONNECTED",
                "MARKET_SUBSCRIPTION_NOT_RELEASABLE",
                "MARKET_SUBSCRIPTION_LIMIT",
            }:
                future.set_exception(exc)
            else:
                future.set_exception(RuntimeError("SNAPSHOT_READ_FAILED"))
        except Exception:
            future.set_exception(RuntimeError("SNAPSHOT_READ_FAILED"))

    def get_gateway_snapshot(self, gateway_name):
        runtime = self.main_engine.runtime
        if gateway_name not in runtime.status.rows:
            raise ValueError("UNKNOWN_GATEWAY")

        def capture():
            status = runtime.snapshot()["gateways"][gateway_name]
            return dict(
                instance_id=runtime.instance_id,
                sequence=self.sequence,
                status=status,
                account_positions={
                    table: runtime.snapshots.view(gateway_name, table) for table in ("accounts", "positions")
                },
                **{name: deepcopy([rpc_record(v) for v in self.table_rows(name, gateway_name)]) for name in TABLES},
            )

        return self.read_on_event_thread(capture)

    def table_rows(self, table, gateway_name=None):
        readers = {
            name: gate.execution_view
            for name, gate in self.main_engine.gateways.items()
            if hasattr(gate, "execution_view")
            and table in {"orders", "active_orders", "trades"}
            and (gateway_name is None or name == gateway_name)
        }
        if gateway_name in readers:
            return readers[gateway_name](table)
        rows = [
            row
            for row in getattr(self.main_engine, "get_all_" + table)()
            if row.gateway_name not in readers and (gateway_name is None or row.gateway_name == gateway_name)
        ]
        for view in readers.values():
            rows.extend(view(table))
        return rows

    def get_server_status(self):
        return self.main_engine.runtime.snapshot()

    def get_commission_rate(self, gateway, vt_symbol):
        target = self.main_engine.gateways.get(gateway)
        if target is None:
            raise ValueError("UNKNOWN_GATEWAY")
        query = getattr(target, "commission", None)
        if query is None:
            raise NotImplementedError("COMMISSION_UNSUPPORTED")
        return query.fetch(
            gateway,
            vt_symbol,
            lambda symbol: self.main_engine.runtime.contract(gateway, symbol),
            self.read_on_event_thread,
        )

    def resolve_contract(self, gateway_name, vt_symbol):
        if not isinstance(vt_symbol, str) or not 1 <= len(vt_symbol) <= 64:
            raise ValueError("INVALID_CONTRACT")
        gateway = self.main_engine.gateways.get(gateway_name)
        if gateway is None:
            return None
        if hasattr(gateway, "resolve_contract"):
            result = gateway.resolve_contract(vt_symbol)
            return self.read_on_event_thread(lambda: rpc_record(result))
        contract = self.read_on_event_thread(lambda: self.main_engine.runtime.contract(gateway_name, vt_symbol))
        return rpc_record(contract) if contract and contract.gateway_name == gateway_name else None

    def get_gateway_capabilities(self, gateway_name):
        runtime = self.main_engine.runtime
        row = runtime.snapshot()["gateways"].get(gateway_name)
        if row is None:
            raise ValueError("UNKNOWN_GATEWAY")
        from .orders import capabilities

        return dict(
            capabilities(runtime, gateway_name),
            trading_account=row.get("trading_account"),
            trading_ready=row["trading_ready"],
        )

    def get_income_capability(self, gateway):
        row = self.main_engine.runtime.status.rows.get(gateway)
        if row is None:
            raise ValueError("UNKNOWN_GATEWAY")
        kind = row["kind"]
        products, sources = [], []
        if kind == "binance_spot" and row["enabled"]:
            from vnpy_binance.binance_income import SOURCES

            sources = [source.name for source in SOURCES]
            products = sorted({product for source in SOURCES for product in source.products})
            types = sorted({income_type for source in SOURCES for income_type in source.types})
        elif kind == "binance_portfolio":
            sources, types = [MARKET], [*TYPES, "INTEREST_EXPENSE", "OTHER", "REBATE"]
        else:
            types = []
        supported = bool(sources)
        return {
            "supported": supported,
            "persistent": supported,
            "historical_query": supported,
            "incremental_sync": supported,
            "complete_within_confirmed_source_intervals": supported,
            "complete_account_ledger": False,
            "supported_income_types": types,
            "supported_product_types": products,
            "sources": sources,
            "preserves_other_types": supported,
        }

    def get_wallet_balances(self, gateway, quote_asset="USDT"):
        runtime = self.main_engine.runtime
        spot = next((entry["name"] for entry in runtime.cfg["gateways"]
                     if entry["kind"] == "binance_spot" and gateway in (entry["name"], entry.get("logical_name"))
                     and entry.get("setting", {}).get("Server") == "REAL"), None) if isinstance(gateway, str) else None
        gate = self.main_engine.gateways.get(spot)
        if gate:
            return gate.get_wallet_balances(quote_asset)
        valid = isinstance(quote_asset, str) and re.fullmatch("[A-Z0-9]{1,20}", quote_asset)
        return dict(ok=False, quote_asset=quote_asset if valid else None, wallets=[], total=None,
                    error="BINANCE_SPOT_OFFLINE" if valid else "INVALID_QUOTE_ASSET",
                    queried_at=datetime.now(timezone.utc).isoformat())

    def get_income_history(self, gateway, filters):
        if not isinstance(gateway, str):
            return {"ok": False, "error": "INVALID_INCOME_GATEWAYS"}
        runtime = self.main_engine.runtime
        supported = self.get_income_capability(gateway)["supported"]
        if not supported:
            return {"ok": False, "error": "INCOME_UNSUPPORTED", "gateway": gateway}
        ledgers = runtime.income_ledgers.get(gateway)
        try:
            if ledgers:
                return query_ledgers(ledgers, filters)
            query_parameters(filters)
        except ValueError as exc:
            return {
                "ok": False,
                "error": str(exc) if str(exc).startswith(("INCOME_", "INVALID_")) else "INVALID_INCOME_QUERY",
                "gateway": gateway,
            }
        except sqlite3.Error:
            pass
        return {
            "ok": True,
            "gateway": gateway,
            "data_state": "unavailable",
            "complete_in_scope": False,
            "sync_state": "unavailable",
            "sync_error": "INCOME_STORAGE_OR_ACCOUNT_UNAVAILABLE",
            "last_sync_at": None,
            "coverage_start": None,
            "coverage_end": None,
            "items": [],
            "next_cursor": None,
        }

    def query_history(self, req, gateway_name):
        gateway = self.main_engine.gateways.get(gateway_name)
        if gateway is None:
            raise ValueError("UNKNOWN_OR_DISABLED_GATEWAY")
        if type(gateway).query_history is BaseGateway.query_history:
            raise NotImplementedError("HISTORY_UNSUPPORTED")
        bars = self.main_engine.query_history(req, gateway_name)
        return [rpc_record(bar) for bar in bars] if bars is not None else None

    def get_market_data_state(self, gateway_name, vt_symbol, stale_after_seconds=60):
        runtime = self.main_engine.runtime
        if gateway_name not in runtime.status.rows:
            raise ValueError("UNKNOWN_GATEWAY")
        if (
            type(stale_after_seconds) not in (int, float)
            or not isfinite(stale_after_seconds)
            or not 1 <= stale_after_seconds <= 86400
        ):
            raise ValueError("INVALID_STALE_THRESHOLD")
        return self.read_on_event_thread(
            lambda: runtime.market_data_state(gateway_name, vt_symbol, stale_after_seconds)
        )

    def get_trade_history_status(self, gateway_name, vt_symbol=None):
        row = self.main_engine.runtime.snapshot()["gateways"].get(gateway_name)
        if row is None:
            raise ValueError("UNKNOWN_GATEWAY")
        symbols = row.get("trade_history")
        result = {
            "gateway": gateway_name,
            "connection": row["state"],
            "initialized": row["trades_initialized"],
            "state": row.get("trade_history_state", "coverage_not_reported"),
            "scope": row.get("trade_history_scope"),
            "symbols": symbols,
        }
        if row["kind"] in ("qmt", "sopt"):
            result.update(
                sync_complete=row.get("trade_history_sync_complete", False),
                trading_day=row.get("trade_history_trading_day"),
                last_sync_at=row.get("trade_history_synced_at"),
                native_cross_day_query=False,
                local_history_persistent=True,
            )
            if vt_symbol is not None:
                result["symbol"] = {"state": result["state"], "synchronized": result["sync_complete"]}
            return result
        if vt_symbol is not None:
            result["symbol"] = (symbols or {}).get(
                vt_symbol,
                {
                    "state": "not_tracked" if symbols is not None else "coverage_not_reported",
                    "synchronized": False,
                },
            )
        return result

    def acquire_market_data(self, gateway_name, vt_symbol, require_release=True):
        runtime = self.main_engine.runtime

        def acquire():
            with runtime.mutex:
                return runtime.market_leases.acquire(gateway_name, vt_symbol, require_release)

        return self.read_on_event_thread(acquire)

    def renew_market_data(self, lease_id):
        from time import monotonic

        leases = self.main_engine.runtime.market_leases
        with self.main_engine.runtime.mutex:
            if lease_id not in leases.leases or leases.leases[lease_id][1] <= monotonic():
                return False
            key, _ = leases.leases[lease_id]
            leases.leases[lease_id] = (key, monotonic() + leases.limits["idle_seconds"])
            return True

    def release_market_data(self, lease_id):
        if not isinstance(lease_id, str) or len(lease_id) != 32:
            raise ValueError("MARKET_LEASE_INVALID")
        runtime = self.main_engine.runtime

        def release():
            with runtime.mutex:
                return runtime.market_leases.release(lease_id)

        return self.read_on_event_thread(release)

    def track_trade_history(self, gateway_name, vt_symbol):
        runtime = self.main_engine.runtime
        if gateway_name not in runtime.status.rows:
            raise ValueError("UNKNOWN_GATEWAY")
        gateway = self.main_engine.gateways.get(gateway_name)
        track = getattr(gateway, "track_trade_history", None)
        if track is None:
            raise NotImplementedError("TRADE_HISTORY_TRACKING_UNSUPPORTED")
        if not runtime.status.snapshot()[gateway_name]["authenticated"]:
            raise RuntimeError("GATEWAY_NOT_AUTHENTICATED")
        contract = self.main_engine.runtime.contract(gateway_name, vt_symbol)
        if contract is None or contract.gateway_name != gateway_name:
            raise ValueError("CONTRACT_GATEWAY_MISMATCH_OR_NOT_INITIALIZED")
        track(contract)
        return self.get_trade_history_status(gateway_name, vt_symbol)

    def pub_probe(self, nonce):
        if not isinstance(nonce, str) or len(nonce) != 32:
            raise ValueError("INVALID_NONCE")
        self.event_engine.put(Event("eCentralProbe", nonce))
        return True

    def process_event(self, event):
        if event.type in (EVENT_TIMER, CONTROL_EVENT, "eCentralPositionsEnd") or not self.server.is_active():
            return
        outgoing = copy(event)
        outgoing.data = rpc_record(event.data, self.local_zone)
        self.sequence += 1
        outgoing.central_sequence = self.sequence
        outgoing.central_instance = self.main_engine.runtime.instance_id
        self.server.publish("", outgoing)

    def close(self):
        super().close()
        if not self.server._context.closed:
            self.server._context.destroy(linger=0)
        self.event_engine.unregister(CONTROL_EVENT, self.on_read)
        self.event_engine.unregister_general(self.process_event)


class CentralRpcApp(RpcServiceApp):
    engine_class = CentralRpcEngine
