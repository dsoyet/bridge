import argparse
import json
import math
import signal
import sys
import time
from datetime import datetime
from decimal import Decimal
from enum import Enum
from importlib.util import find_spec

from .config import load
from .client import Client


def serve(cfg):
    from .service import Runtime

    stopped = False

    def stop(*_):
        nonlocal stopped
        stopped = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, stop)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, stop)
    runtime = Runtime(cfg)
    try:
        while not stopped:
            time.sleep(0.5)
    finally:
        runtime.close()


def doctor(cfg):
    modules = {
        "ib": "vnpy_ib",
        "ctp": "vnpy_ctp",
        "sopt": "vnpy_sopt",
        "binance_spot": "vnpy_binance",
        "binance_portfolio": "vnpy_binance",
        "qmt": "cfquant",
    }
    missing = [
        g["name"]
        for g in cfg["gateways"]
        if g.get("enabled") and g["kind"] in modules and not find_spec(modules[g["kind"]])
    ]
    return dict(name=cfg["name"], missing_plugins=missing, readonly=not cfg.get("allow_trading", False))


def run(args):
    if args.command in ("doctor", "serve"):
        cfg = load(args.config)
        return doctor(cfg) if args.command == "doctor" else serve(cfg)
    if not args.instance:
        raise ValueError("--instance required")
    g = args.gateway
    with Client(args.instance, args.config) as client:
        cmd = args.command
        if cmd == "status":
            return client.status()
        if cmd == "gateways":
            return client.capabilities(g) if g else client.gateways()
        if cmd in ("accounts", "positions", "contracts", "trades"):
            return getattr(client, "get_" + cmd)(g)
        if cmd == "orders":
            if args.request_id:
                if not g or not args.account:
                    raise ValueError("--gateway and --account required")
                return client.operation(g, args.account, args.request_id)
            return client.get_orders(g, active=args.active)
        if not g:
            raise ValueError("--gateway required")
        if cmd == "quote":
            client.subscribe(g, args.symbol)
            end = time.monotonic() + client.timeout / 1000
            while True:
                quote = client.quote(g, args.symbol)
                if quote["state"] == "live" or time.monotonic() >= end:
                    return quote
                time.sleep(0.1)
        if cmd == "income":
            return client.income(
                g,
                **{
                    k: v
                    for k, v in vars(args).items()
                    if k in ("start", "end", "cursor", "limit") and v is not None
                },
            )
        if args.action == "cancel":
            return client.cancel(g, args.account, args.order_id, request_id=args.request_id)
        from vnpy.trader.constant import Exchange, Direction, Offset, OrderType
        from vnpy.trader.object import OrderRequest

        if (args.type == "MARKET") != (args.price is None):
            raise ValueError("Price required except for MARKET")
        symbol, exchange = args.symbol.rsplit(".", 1)
        req = OrderRequest(
            symbol,
            Exchange(exchange),
            Direction[args.direction],
            OrderType[args.type],
            args.volume,
            args.price,
            Offset[args.offset],
        )
        return client.submit(
            g,
            args.account,
            req,
            request_id=args.request_id,
            time_in_force=args.tif,
            post_only=args.post_only,
            reduce_only=args.reduce_only,
        )


def encode(value):
    if isinstance(value, Enum):
        return value.name
    if isinstance(value, (Decimal, datetime)):
        return str(value)
    return vars(value)


def json_value(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(item) for item in value]
    if value is None or isinstance(value, (int, float, str, bool)):
        return value
    return json_value(encode(value))


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(prog="bridge")
    parser.add_argument("--config", default="config.toml")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--instance")
    parser.add_argument("--gateway")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in "serve doctor status gateways accounts positions contracts trades".split():
        commands.add_parser(name)
    orders = commands.add_parser("orders")
    orders.add_argument("--active", action="store_true")
    orders.add_argument("--request-id")
    orders.add_argument("--account")
    commands.add_parser("quote").add_argument("--symbol", required=True)
    income = commands.add_parser("income")
    for key in ("start", "end", "cursor"):
        income.add_argument("--" + key)
    income.add_argument("--limit", type=int)
    actions = commands.add_parser("order").add_subparsers(dest="action", required=True)
    submit = actions.add_parser("submit")
    cancel = actions.add_parser("cancel")
    for sub in submit, cancel:
        sub.add_argument("--account", required=True)
        sub.add_argument("--request-id", required=True)
    cancel.add_argument("--order-id", required=True)
    submit.add_argument("--symbol", required=True)
    submit.add_argument("--direction", choices=["LONG", "SHORT"], required=True)
    submit.add_argument("--offset", required=True)
    submit.add_argument("--type", required=True, choices=["LIMIT", "MARKET", "FAK", "FOK"])
    submit.add_argument("--volume", type=Decimal, required=True)
    submit.add_argument("--price", type=Decimal)
    submit.add_argument("--tif")
    submit.add_argument("--post-only", action="store_true")
    submit.add_argument("--reduce-only", action="store_true")
    args = parser.parse_args()
    try:
        result = run(args)
        if result is None:
            return
        if args.json:
            print(json.dumps(json_value(result), allow_nan=False, ensure_ascii=False))
        else:
            for row in result if isinstance(result, list) else [result]:
                if not isinstance(row, dict):
                    row = vars(row)
                print("  ".join(f"{k}={v}" for k, v in row.items() if v is not None and v != ""))
        if isinstance(result, dict) and (
            result.get("missing_plugins") or result.get("state") in ("REJECTED", "UNKNOWN")
        ):
            return 1
    except Exception as exc:
        error = type(exc).__name__ if isinstance(exc, KeyError) else str(exc)
        print(json.dumps(dict(error=error)) if args.json else error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
