import ipaddress
import tomllib
import os
import re
from pathlib import Path

KINDS = {"ctp", "sopt", "binance_spot", "binance_portfolio", "ib", "mock", "qmt"}


def load(path):
    path = Path(path).resolve()
    cfg = read(path).get("server")
    if not cfg or not cfg.get("name"):
        raise ValueError("Missing server.name")
    return validate(cfg, path)


def read(path):
    return tomllib.loads(Path(path).read_text(encoding="utf-8-sig"))


def expand_binance(gateways):
    for entry in gateways:
        if entry["kind"] != "binance":
            yield entry
            continue
        name = entry["name"]
        options = entry.get("setting")
        if (not isinstance(options, dict) or options.keys() - {"api_key", "api_secret", "spot_name", "portfolio_name"}
                or not all(isinstance(options.get(k), str) and options[k].strip() for k in ("api_key", "api_secret"))):
            raise ValueError("Invalid Binance credentials or settings")
        prefix, sep, suffix = name.partition("_")
        for market, tag in (("spot", "SPOT"), ("portfolio", "PM")):
            child = options.get(market + "_name", f"{prefix}_{tag}{sep}{suffix}")
            yield dict(entry, name=child, kind="binance_" + market, logical_name=name, setting={
                "API Key": options["api_key"], "API Secret": options["api_secret"], "Server": "REAL",
                "Kline Stream": "False", "Proxy Host": "", "Proxy Port": 0,
            })


def validate(cfg, path):
    from .market_leases import market_limits

    market_limits(cfg)
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cfg["name"]):
        raise ValueError("Invalid instance name")
    if "income_history" in cfg:
        from .income import duration_config

        duration_config(cfg)
    for key in ("allow_trading", "allow_connections", "trusted_network"):
        if type(cfg.get(key, False)) is not bool:
            raise ValueError(f"{key} must be a boolean")
    rpc = cfg.setdefault("rpc", {})
    rpc.setdefault("rep", "tcp://127.0.0.1:4101")
    rpc.setdefault("pub", "tcp://127.0.0.1:4102")
    for address in rpc.values():
        match = re.fullmatch(r"tcp://([\d.]+):(\d+)", address)
        if not match or not 1 <= int(match[2]) <= 65535:
            raise ValueError("RPC requires an explicit IPv4 TCP address and valid port")
        check_address(match[1], int(match[2]), cfg.get("trusted_network"))
    if rpc["rep"] == rpc["pub"]:
        raise ValueError("REQ and PUB must use different addresses")
    gateways = cfg.setdefault("gateways", [])
    names = set()
    for entry in gateways:
        if entry["kind"] == "binance":
            name = entry["name"]
            if not re.fullmatch("[A-Z][A-Z0-9_]{0,47}", name) or name in names:
                raise ValueError("Invalid or duplicate Binance name")
            names.add(name)
        elif "logical_name" in entry:
            raise ValueError("Reserved gateway field")
    cfg["gateways"] = gateways = list(expand_binance(gateways))
    if sum(gateway.get("kind") == "qmt" and gateway.get("enabled", False) for gateway in gateways) > 1:
        raise ValueError("QMT SDK requires one enabled local bridge per Trading Server process")
    for gateway in gateways:
        name = gateway["name"]
        if not re.fullmatch("[A-Z][A-Z0-9_]{0,47}", name) or name in names:
            raise ValueError("Gateway names must be unique uppercase identifiers")
        names.add(name)
        if gateway["kind"] not in KINDS:
            raise ValueError("Unsupported gateway kind")
        for key in ("enabled", "auto_connect"):
            if type(gateway.get(key, False)) is not bool:
                raise ValueError(f"{key} must be boolean")
        if not isinstance(gateway.get("setting", {}), dict):
            raise ValueError("Invalid gateway setting")
    if cfg.get("allow_trading") and "execution" not in cfg:
        raise ValueError("Missing private execution endpoint")
    if "execution" in cfg:
        endpoint = cfg["execution"]
        check_address(endpoint["host"], endpoint["port"], cfg.get("trusted_network"))
        check_address(endpoint["source"], 1, cfg.get("trusted_network"))
    default = (
        Path(os.environ.get("LOCALAPPDATA") or os.environ.get("XDG_DATA_HOME") or Path.home() / ".local/share")
        / "bridge"
        / cfg["name"]
    )
    cfg["runtime"] = str((path.parent / cfg.get("runtime", default)).resolve())
    if "oms_snapshot_path" in cfg:
        cfg["oms_snapshot_path"] = str((path.parent / cfg["oms_snapshot_path"]).resolve())
    return cfg


def check_address(host, port, trusted=True):
    ip = ipaddress.IPv4Address(host)
    private = any(
        ip in ipaddress.ip_network(cidr)
        for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10")
    )
    if not (ip.is_loopback or trusted and private) or type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("Private IPv4 address and valid port required")
