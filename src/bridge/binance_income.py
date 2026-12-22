"""Binance signed Spot wallet and Earn history sources."""

from concurrent.futures import Future
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, DecimalException
from functools import partial
import hashlib
import json
from threading import Lock
from time import monotonic, sleep

from .income import DAY, IncomeData, IncomeError, IncomeLedger, scan
from .time_semantics import epoch_millis

SPOT_ACCOUNT = "SPOT"
WALLET = "binance_spot_dividends"
BFUSD_REWARDS = "binance_bfusd_rewards"
BFUSD_ASSET_TRANSITION = 1762905600000  # 2025-11-12T00:00:00Z


@dataclass(frozen=True)
class SpotSource:
    name: str
    path: str
    mode: str
    types: tuple
    products: tuple = ()
    transfer: str | None = None


def bfusd(name, endpoint, mode, types):
    return SpotSource("binance_bfusd_" + name, "/sapi/v1/bfusd/history/" + endpoint, mode, types, ("BFUSD",))


SOURCES = (
    SpotSource(WALLET, "/sapi/v1/asset/assetDividend", "dividend", ("EARN_REWARD", "OTHER"), ("BFUSD",)),
    bfusd("rewards", "rewardsHistory", "bfusd_reward", ("EARN_REWARD",)),
    bfusd("subscription", "subscriptionHistory", "bfusd_in", ("TRANSFER",)),
    bfusd("redemption", "redemptionHistory", "bfusd_out", ("TRANSFER",)),
    SpotSource("binance_simple_earn_flexible", "/sapi/v1/simple-earn/flexible/history/rewardsRecord",
               "flexible", ("EARN_REWARD", "OTHER"), ("SIMPLE_EARN_FLEXIBLE",)),
    SpotSource("binance_simple_earn_locked", "/sapi/v1/simple-earn/locked/history/rewardsRecord",
               "locked", ("EARN_REWARD", "OTHER"), ("SIMPLE_EARN_LOCKED",)),
    SpotSource("binance_spot_to_portfolio", "/sapi/v1/asset/transfer", "transfer", ("TRANSFER",),
               transfer="MAIN_PORTFOLIO_MARGIN"),
    SpotSource("binance_portfolio_to_spot", "/sapi/v1/asset/transfer", "transfer", ("TRANSFER",),
               transfer="PORTFOLIO_MARGIN_MAIN"),
    SpotSource("binance_spot_deposits", "/sapi/v1/capital/deposit/hisrec", "deposit", ("DEPOSIT", "TRANSFER")),
    SpotSource("binance_spot_withdrawals", "/sapi/v1/capital/withdraw/history", "withdrawal", ("WITHDRAWAL", "TRANSFER")),
)


def signed_get(rest, path, params, *, timeout=25):
    result = Future()

    def ok(data, request):
        result.set_result(data)

    def failed(status, request):
        response = request.response
        try:
            code = response.json().get("code")
        except (AttributeError, ValueError):
            code = None
        wait = 0
        if status in (418, 429):
            try:
                wait = max(60, min(86400, int(response.headers.get("Retry-After", 60))))
            except (AttributeError, TypeError, ValueError):
                wait = 120
        error = f"INCOME_BINANCE_{code}" if type(code) is int else f"INCOME_HTTP_{status}"
        result.set_exception(IncomeError(error, wait))

    def transport_error(*args):
        result.set_exception(IncomeError("INCOME_TRANSPORT_ERROR"))

    rest.add_request("GET", path, callback=ok, params=params, data={"signed": True},
                     on_failed=failed, on_error=transport_error)
    try:
        return result.result(timeout=timeout)
    except TimeoutError:
        raise IncomeError("INCOME_UPSTREAM_TIMEOUT") from None


class PacedSpotReads:
    def __init__(self, rest):
        self.rest = rest
        self.lock = Lock()
        self.next_request = 0.0
        self.blocked_until = 0.0

    def __call__(self, path, params):
        with self.lock:
            now = monotonic()
            if now < self.blocked_until:
                raise IncomeError("INCOME_SPOT_RATE_LIMIT", int(self.blocked_until - now) + 1)
            if now < self.next_request:
                sleep(self.next_request - now)
            self.next_request = monotonic() + 1.25
        try:
            return signed_get(self.rest, path, params)
        except IncomeError as exc:
            if exc.cooldown:
                with self.lock:
                    self.blocked_until = max(self.blocked_until, monotonic() + exc.cooldown)
            raise


def fetch_page(read, source, start, end, size, page=1):
    params = {"startTime": start, "endTime": end}
    capital = source.mode in {"deposit", "withdrawal"}
    if source.mode == "dividend" or capital:
        params["limit"] = size
    else:
        params.update(current=page, size=size)
    if source.transfer:
        params["type"] = source.transfer
    if source.mode == "flexible":
        params["type"] = "ALL"
    raw = read(source.path, params)
    if capital and isinstance(raw, list):
        raw = {"rows": raw, "total": len(raw)}
    if (source.mode == "transfer" and isinstance(raw, dict) and type(raw.get("total")) is int
            and raw["total"] == 0 and "rows" not in raw):
        return [], 0
    if not isinstance(raw, dict) or not isinstance(raw.get("rows"), list):
        code = raw.get("code") if isinstance(raw, dict) else None
        raise IncomeError(f"INCOME_BINANCE_{code}" if type(code) is int else "INCOME_MALFORMED_RESPONSE")
    total, rows = raw.get("total"), raw["rows"]
    if type(total) is not int or total < len(rows) or len(rows) > size:
        raise IncomeError("INCOME_MALFORMED_RESPONSE")
    time_key = {"dividend": "divTime", "transfer": "timestamp", "deposit": "insertTime",
                "withdrawal": "applyTime"}.get(source.mode, "time")
    normalized = []
    for row in rows:
        stamp = row.get(time_key) if isinstance(row, dict) else None
        if source.mode == "withdrawal" and isinstance(stamp, str):
            try:
                stamp = epoch_millis(datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc))
            except ValueError:
                raise IncomeError("INCOME_MALFORMED_RESPONSE") from None
        if type(stamp) is not int or not start <= stamp <= end:
            raise IncomeError("INCOME_MALFORMED_RESPONSE")
        normalized.append(row | {"time": stamp})
    return normalized, total


def scan_dividends(fetch, start, end):
    def rows(left, right, size):
        batch, total = fetch(left, right, size)
        if len(batch) < size and total != len(batch):
            raise IncomeError("INCOME_INCOMPLETE_PAGE")
        return batch

    yield from scan(rows, start, end, limit=500)


def scan_pages(fetch, start, end, size=100, budget=40):
    rows = []
    total = None
    for page in range(1, budget + 1):
        batch, count = fetch(start, end - 1, size, page)
        if total is not None and count != total:
            raise IncomeError("INCOME_PAGE_COUNT_CHANGED")
        total = count
        rows.extend(batch)
        if len(rows) == total:
            # A repeated page can have a plausible total but incomplete records.
            if len({json.dumps(row, sort_keys=True) for row in rows}) != len(rows):
                raise IncomeError("INCOME_DUPLICATE_UPSTREAM_PAGE")
            yield start, end, rows, True
            return
        if len(rows) > total or len(batch) < size:
            raise IncomeError("INCOME_INCOMPLETE_PAGE")
    if start + 1 >= end:
        raise IncomeError("INCOME_PAGE_BUDGET")
    middle = (start + end) // 2
    yield from scan_pages(fetch, start, middle, size, budget)
    yield from scan_pages(fetch, middle, end, size, budget)


def amount_of(value):
    if not isinstance(value, str) or len(value) > 100:
        raise ValueError
    val = Decimal(value)
    if not val.is_finite() or not -32 <= val.as_tuple().exponent <= 32 or len(val.as_tuple().digits) > 40:
        raise ValueError
    return val


def parse_spot(source, gateway, row):
    try:
        return _parse_spot(source, gateway, row)
    except (KeyError, TypeError, ValueError, DecimalException):
        raise IncomeError("INCOME_MALFORMED_RESPONSE") from None


def _parse_spot(source, gateway, row):
    mode = source.mode
    stamp = row["time"]
    product = source.products[0] if source.products else None
    product_id = "BFUSD" if product == "BFUSD" else None
    extra = {}
    if mode == "bfusd_reward":
        asset = row.get("rewardAsset")
        if asset is None and stamp >= BFUSD_ASSET_TRANSITION:
            asset = "BFUSD"  # Binance changed the payout denomination on this date.
            extra["asset_basis"] = "bfusd_product_terms"
        amount = amount_of(row["rewardsAmount"])
        kind, original = "EARN_REWARD", "BFUSD_REWARDS_HISTORY"
        extra["bfusd_daily_role"] = "product"
    elif mode == "dividend":
        asset, amount, original = row["asset"], amount_of(row["amount"]), row["enInfo"]
        direction = row.get("direction")
        if direction not in (None, -1, 1):
            raise ValueError
        if direction is not None:
            amount = abs(amount) * direction
        label = original.strip().casefold()
        if label == "bfusd daily reward":
            kind = "EARN_REWARD"
            extra["bfusd_daily_role"] = "credit"
        elif label == "appreciation campaign bfusd distribution" and asset == "BFUSD":
            kind = "EARN_REWARD"
        else:
            kind = "OTHER"
            product = product_id = None
    elif mode in ("bfusd_in", "bfusd_out", "transfer"):
        status = row["status"]
        if status not in ("SUCCESS", "CONFIRMED"):
            return None
        asset, amount = row["asset"], amount_of(row["amount"])
        original = source.transfer or ("BFUSD_SUBSCRIPTION" if mode == "bfusd_in" else "BFUSD_REDEMPTION")
        kind = "TRANSFER"
        if mode != "transfer" or source.transfer == "MAIN_PORTFOLIO_MARGIN":
            amount = -abs(amount)
        else:
            amount = abs(amount)
        for field in ("receiveAsset", "receiveAmount", "fee", "arrivalTime"):
            if field in row:
                extra[field] = row[field]
    elif mode in {"deposit", "withdrawal"}:
        deposit = mode == "deposit"
        if row.get("walletType", 0) != 0 or row.get("status") not in ((1, 6) if deposit else (6,)):
            return None
        asset = row["coin"]
        amount = abs(amount_of(row["amount"])) * (1 if deposit else -1)
        original = "DEPOSIT" if deposit else "WITHDRAWAL"
        kind = "TRANSFER" if row.get("transferType") == 1 else original
        if row.get("transactionFee") is not None:
            extra["network_fee"] = format(amount_of(row["transactionFee"]), "f")
    else:
        asset, original = row["asset"], row.get("type") or mode.upper() + "_REWARD"
        amount = amount_of(row["rewards"] if mode == "flexible" else row["amount"])
        kind = "EARN_REWARD" if original in {"BONUS", "REALTIME", "REWARDS", "Locked Rewards",
                                             "LOCKED_REWARD", "FLEXIBLE_REWARD"} else "OTHER"
        product_id = row.get("projectId") or row.get("productId")
        if "positionId" in row:
            extra["position_id"] = str(row["positionId"])
    if not isinstance(asset, str) or not asset or len(asset) > 32 or not isinstance(original, str):
        raise ValueError
    exchange_id = row.get("tranId") or row.get("id") or row.get("transactionId")
    if exchange_id is None:
        # The product endpoint has no transaction ID. Exclude mutable APR and
        # balances from the deterministic key used for overlapping sync.
        exact = format(amount, "f")
        if "." in exact:
            exact = exact.rstrip("0").rstrip(".")
        basis = [source.name, stamp, asset, exact, original, product_id,
                 extra.get("position_id")]
        exchange_id = "derived-" + hashlib.sha256(json.dumps(basis, separators=(",", ":")).encode()).hexdigest()
        extra["transaction_id_basis"] = "deterministic_source_fields"
    return IncomeData(gateway, SPOT_ACCOUNT, source.name, None, None, kind, amount, asset, stamp,
                      str(exchange_id), None, extra, original, product, str(product_id) if product_id else None)


def make_spot_ledgers(path, gateway, api_key, rest, online, log, cfg):
    spot_cfg = dict(cfg)
    income_cfg = cfg.get("income_history", {})
    spot_cfg["income_history"] = income_cfg | {"interval_seconds": max(300, income_cfg.get("interval_seconds", 60))}
    read = PacedSpotReads(rest)
    return [
        IncomeLedger(path, gateway, api_key, partial(fetch_page, read, source), online, log, spot_cfg,
                     source=source.name, account=SPOT_ACCOUNT, parse=partial(parse_spot, source),
                     scanner=scan_dividends if source.mode in {"dividend", "deposit", "withdrawal"} else scan_pages,
                     products=source.products, types=source.types,
                     retention=partial(spot_retention, source))
        for source in SOURCES
    ]


def spot_retention(source, now):
    return now - (89 if source.mode in {"deposit", "withdrawal"} else 179) * DAY
