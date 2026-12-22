"""Instance extension only. Never changes installed vn.py sources."""

import re
from functools import wraps
from threading import RLock


class TradingDisabled(PermissionError):
    pass


class Policy:
    def __init__(self, allow_trading=False):
        self.allow_trading = allow_trading
        self.secrets = set()
        self.lock = RLock()

    def remember(self, setting):
        with self.lock:
            for key, value in setting.items():
                if any(
                    s in key.lower()
                    for s in (
                        "token", "password",
                        "secret",
                        "key",
                        "密码",
                        "授权",
                        "用户",
                        "账户",
                        "经纪商",
                        "服务器",
                        "产品名称",
                    )
                ):
                    if isinstance(value, str) and len(value) >= 3:
                        self.secrets.add(value)

    def redact(self, message):
        text = str(message)
        with self.lock:
            for secret in sorted(self.secrets, key=len, reverse=True):
                text = text.replace(secret, "[REDACTED]")
        text = re.sub(
            r"(?i)(signature|authorization|api[-_ ]?key|api[-_ ]?secret|password)([\s\"\x27:=]+)[^\s,}\"\x27]+",
            r"\1\2[REDACTED]",
            text,
        )
        text = re.sub(r"wss?://\S+", "[WEBSOCKET_URL_REDACTED]", text)
        return text

    def trading(self, *args, **kwargs):
        if not self.allow_trading:
            raise TradingDisabled("REAL_TRADING_DISABLED")

    def rest(self, method, path):
        if method.upper() == "GET":
            return
        # Listen-key lifecycle maintains a private data connection, not an order.
        if path.rstrip("/").endswith(("listenKey", "userDataStream")):
            return
        if (
            self.allow_trading
            and path == "/papi/v1/um/order"
            and method.upper() in {"POST", "DELETE"}
        ):
            return
        if self.allow_trading and re.fullmatch(
            r"/(?:api|fapi|dapi)/v\d+/(?:order|batchOrders|allOpenOrders)", path
        ):
            return
        raise TradingDisabled("REST_MUTATION_DISABLED")

    def packet(self, packet):
        method = packet.get("method", "")
        if method in {
            "SUBSCRIBE",
            "UNSUBSCRIBE",
            "LIST_SUBSCRIPTIONS",
            "session.logon",
            "session.status",
            "userDataStream.subscribe",
            "userDataStream.subscribe.signature",
            "userDataStream.unsubscribe",
            "userDataStream.start",
            "userDataStream.ping",
            "userDataStream.stop",
            "ping",
            "time",
            "account.status",
            "order.status",
        }:
            return
        if self.allow_trading and method in {"order.place", "order.cancel"}:
            return
        raise TradingDisabled("WEBSOCKET_MUTATION_DISABLED")


def wrap(obj, method, check):
    if not hasattr(obj, method):
        return
    original = getattr(obj, method)

    @wraps(original)
    def guarded(*args, **kwargs):
        check(*args, **kwargs)
        return original(*args, **kwargs)

    setattr(obj, method, guarded)


def protect(gateway, policy):
    for method in (
        "send_order",
        "cancel_order",
        "send_orders",
        "cancel_orders",
        "send_quote",
        "cancel_quote",
    ):
        wrap(gateway, method, policy.trading)
    td = getattr(gateway, "td_api", None)
    if td:
        for method in (
            "reqOrderInsert",
            "reqOrderAction",
            "reqQuoteInsert",
            "reqQuoteAction",
            "reqExecOrderInsert",
            "reqExecOrderAction",
            "reqCombActionInsert",
            "reqFromBankToFutureByFuture",
            "reqFromFutureToBankByFuture",
        ):
            wrap(td, method, policy.trading)
    api = getattr(gateway, "api", None)
    client = getattr(api, "client", None)
    if client:
        for method in (
            "placeOrder",
            "cancelOrder",
            "reqGlobalCancel",
            "exerciseOptions",
        ):
            wrap(client, method, policy.trading)
    for name in ("rest_api", "trade_api", "user_api", "md_api"):
        obj = getattr(gateway, name, None)
        if obj is None:
            continue
        if hasattr(obj, "add_request"):

            def check_rest(*args, **kwargs):
                policy.rest(
                    kwargs.get("method", args[0] if args else ""),
                    kwargs.get("path", args[1] if len(args) > 1 else ""),
                )

            wrap(obj, "add_request", check_rest)
            wrap(obj, "request", check_rest)
        if hasattr(obj, "send_packet"):
            wrap(obj, "send_packet", lambda packet: policy.packet(packet))
