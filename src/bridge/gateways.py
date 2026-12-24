"""Native gateways with instance-level safety and completion observations."""

from threading import local
from copy import copy
from datetime import datetime, timezone
from importlib import import_module
from tzlocal import get_localzone

from .safety import protect
from .snapshots import snapshot_record
from .time_semantics import utc_time


def gateway_class(kind):
    module, name, extra = {
        "ctp": ("vnpy_ctp", "CtpGateway", "ctp"),
        "sopt": ("vnpy_sopt", "SoptGateway", "sopt"),
        "ib": ("vnpy_ib", "IbGateway", "ib"),
        "binance_spot": ("vnpy_binance", "BinanceSpotGateway", "binance"),
        "binance_portfolio": ("vnpy_binance", "BinancePortfolioGateway", "binance"),
        "mock": (".mock", "MockGateway", None),
        "qmt": (".qmt", "QmtGateway", None),
    }[kind]
    try:
        return getattr(import_module(module, __package__), name)
    except ModuleNotFoundError as exc:
        if extra is None or exc.name != f"vnpy_{extra}":
            raise
        raise RuntimeError(f"Gateway {kind} requires uv sync --locked --extra {extra}") from exc


def instrument(gateway, kind, status, policy, collision_check, position_complete, *,
               snapshots, data_dir=None):
    name = gateway.gateway_name
    binance_local_zone = get_localzone() if kind.startswith("binance") else None

    def update(**values):
        status.update(name, **values)

    def disconnect(*_):
        status.disconnected(name)

    protect(gateway, policy)
    if kind == "qmt":
        gateway.observe_state = update
        gateway.claim_contract = collision_check
        gateway.complete_positions = lambda seen: position_complete(name, seen)
        gateway.snapshots = snapshots
    log = gateway.write_log
    # Vendor diagnostics may contain raw packets, response bodies or authenticated URLs.
    gateway.write_log = (lambda message: None) if kind.startswith("binance") else lambda message: log(policy.redact(message))
    collector = local()
    capture_tables = {"on_account": ("accounts", "vt_accountid"),
                      "on_position": ("positions", "vt_positionid")}

    def observe(method, data):
        table, identity = capture_tables[method]
        row = snapshot_record(data, table)
        bucket = getattr(collector, "snapshot_rows", None)
        if bucket is not None and table in bucket:
            bucket[table][row[identity]] = row
        elif kind in {"ib", "binance_spot"}:
            snapshots.delta(name, table, row)

    def finish(table, token, rows, trading_day=None):
        selected = [row for row in rows.values()
                    if table != "positions" or float(row.get("volume") or 0)]
        if snapshots.complete(name, table, token, selected, trading_day):
            return True
        snapshots.fail(name, table, token)
        return False

    def begin_snapshot(*tables, keep_confirmed=False):
        epoch, _ = status.snapshot_evidence(name)
        def begin():
            return {table: snapshots.begin(name, table) for table in tables}

        tokens = None if keep_confirmed else begin()

        def publish(emit):
            if epoch != status.snapshot_evidence(name)[0]:
                return False
            current = tokens or begin()
            if not all(snapshots.is_current(name, t, token) for t, token in current.items()):
                return False
            if emit is None:
                for table, token in current.items():
                    snapshots.fail(name, table, token)
                return False
            rows = {table: {} for table in tables}
            collector.snapshot_rows = rows
            try:
                emit()
            finally:
                collector.snapshot_rows = None
            if kind.startswith("binance"):
                update(network=True, authenticated=True)
            for table, token in current.items():
                if table != "orders" and not finish(table, token, rows[table], getattr(gateway, "trading_day", None)):
                    return False
            if "positions" in rows:
                position_complete(name, set(rows["positions"]))
            return True

        return publish

    if kind in ("ib", "ctp", "sopt") or kind.startswith("binance"):
        gateway.begin_snapshot = begin_snapshot
        gateway.observe_state = update

    for event_method in (
        "on_account",
        "on_position",
        "on_order",
        "on_trade",
        "on_contract",
        "on_tick",
    ):
        native = getattr(gateway, event_method)

        def provenance(data, native=native, event_method=event_method):
            data = copy(data)
            data.source_market = kind
            data.source_account = getattr(gateway, "source_account", None)
            if event_method == "on_tick" and binance_local_zone is not None:
                data._rpc_localtime_utc = utc_time(
                    data.localtime, binance_local_zone, observed_at=datetime.now(timezone.utc)
                )
            if kind.startswith("binance") and hasattr(data, "accountid"):
                data.source_currency = getattr(data, "quote_currency", data.accountid)
            elif kind in ("qmt", "ctp", "sopt", "ib"):
                data.source_currency = getattr(data, "source_currency", None)
            else:
                data.source_currency = None
            if event_method in capture_tables:
                observe(event_method, data)
            native(data)

        setattr(gateway, event_method, provenance)

    for method, flag in [("on_contract", "contracts_seen"), ("on_tick", "last_tick")]:
        original = getattr(gateway, method)

        def emit(data, method=method, flag=flag, original=original):
            if not collision_check(data):
                return
            update(
                **{
                    flag: datetime.now(timezone.utc).isoformat()
                    if flag == "last_tick"
                    else True
                }
            )
            original(data)

        setattr(gateway, method, emit)
    if kind in ("ctp", "sopt"):
        gateway.on_connection_lost = disconnect
        if kind == "ctp":
            gateway.enable_sync()
    elif kind == "ib":
        from .executions import attach_history

        gateway.on_recovery = lambda: status.connecting(name)
        gateway.on_connection_lost = disconnect
        gateway.enable_sync(str(data_dir / "ib_contract_data.db") if data_dir else None)
        attach_history(gateway, snapshots.path, {}, kind, None)
    elif kind == "binance_portfolio":
        from .portfolio import Journal
        gateway.enable_reconciliation(Journal(name))
    elif kind == "binance_spot":
        gateway.managed = True
        gateway.on_connection_lost = lambda **flags: status.disconnected(name, **flags)
