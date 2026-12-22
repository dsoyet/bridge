"""Private, read-only account ledger, separate from OMS and trade caches."""

import base64
import calendar
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from decimal import Decimal, DecimalException
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import sqlite3
from threading import Event, Lock, Thread
from time import time_ns

from .time_semantics import EPOCH, epoch_millis

PATH = "/papi/v1/um/income"
MARKET = "binance_portfolio_um"
ACCOUNT = "PORTFOLIO_USD"
DAY = 86_400_000
PAGE_SIZE = 1000
TYPES = ("FUNDING_FEE", "REALIZED_PNL", "COMMISSION", "TRANSFER")
TAXONOMY = {*TYPES, "EARN_REWARD", "INTEREST_INCOME", "INTEREST_EXPENSE", "REBATE",
            "DEPOSIT", "WITHDRAWAL", "OTHER"}


class IncomeError(Exception):
    def __init__(self, code, cooldown=0):
        super().__init__(code)
        self.cooldown = cooldown


@dataclass(frozen=True)
class IncomeData:
    gateway_name: str
    source_account: str
    source_market: str
    symbol: str | None
    vt_symbol: str | None
    income_type: str
    amount: Decimal
    asset: str
    time_ms: int
    transaction_id: str
    trade_id: str | None
    extra: dict
    original_income_type: str | None = None
    product_type: str | None = None
    product_id: str | None = None

    def payload(self):
        row = asdict(self)
        row["amount"] = format(self.amount, "f")
        row["datetime"] = iso(row.pop("time_ms"))
        return json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def iso(ms):
    return (EPOCH + timedelta(milliseconds=ms)).isoformat() if ms is not None else None


def contract_id(symbol):
    if symbol is None:
        return None
    delivery = symbol.rsplit("_", 1)
    suffix = "_BINANCE.GLOBAL" if len(delivery) == 2 and len(delivery[1]) == 6 and delivery[1].isdigit() else "_SWAP_BINANCE.GLOBAL"
    return symbol + suffix


def parse_income(gateway, row):
    def field(name, optional=False, identifier=False):
        value = row.get(name)
        if optional and value in (None, ""):
            return None
        if identifier and type(value) is int:
            value = str(value)
        if not isinstance(value, str) or not value or len(value) > 100:
            raise ValueError(name)
        return value

    try:
        symbol = field("symbol", optional=True)
        stamp = row["time"]
        if type(stamp) is not int or not 0 <= stamp < 253402300800000:
            raise ValueError("time")
        amount = Decimal(field("income"))
        if not amount.is_finite() or not -32 <= amount.as_tuple().exponent <= 32 or len(amount.as_tuple().digits) > 40:
            raise ValueError("income")
        return IncomeData(
            gateway, ACCOUNT, MARKET, symbol, contract_id(symbol),
            field("incomeType"), amount, field("asset"), stamp, field("tranId", identifier=True),
            field("tradeId", optional=True, identifier=True),
            {"info": field("info", optional=True)},
        )
    except (AttributeError, KeyError, TypeError, ValueError, DecimalException):
        raise IncomeError("INCOME_MALFORMED_RESPONSE") from None


def now_ms():
    return time_ns() // 1_000_000


def retention_floor(now):
    date = EPOCH + timedelta(milliseconds=now)
    index = date.year * 12 + date.month - 4
    year, zero_month = divmod(index, 12)
    month = zero_month + 1
    day = min(date.day, calendar.monthrange(year, month)[1])
    return epoch_millis(date.replace(year=year, month=month, day=day)) + DAY


def intervals(ranges):
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged


def gaps(start, end, coverage):
    if start >= end:
        return
    for left, right in coverage:
        if left > start:
            yield start, min(left, end)
        start = max(start, right)
        if start >= end:
            return
    if start < end:
        yield start, end


def scan(fetch, start, end, limit=PAGE_SIZE, budget=64):
    """Yield (left, right, rows, complete) for half-open millisecond ranges."""
    stack = [(start, end)]
    while stack:
        left, right = stack.pop()
        if budget <= 0:
            raise IncomeError("INCOME_SYNC_BUDGET")
        budget -= 1
        rows = fetch(left, right - 1, limit)
        if not isinstance(rows, list) or len(rows) > limit or any(
            not isinstance(row, dict) or type(row.get("time")) is not int
            or not left <= row["time"] < right for row in rows
        ):
            raise IncomeError("INCOME_MALFORMED_RESPONSE")
        if len(rows) < limit or right - left == 1:
            yield left, right, rows, len(rows) < limit
        else:
            middle = (left + right) // 2
            stack.extend(((middle, right), (left, middle)))


SCHEMA = """
CREATE TABLE IF NOT EXISTS income_entry (
    ledger TEXT NOT NULL, income_type TEXT NOT NULL, transaction_id TEXT NOT NULL,
    time_ms INTEGER NOT NULL, contract TEXT, asset TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY (ledger, income_type, transaction_id)
);
CREATE INDEX IF NOT EXISTS income_time ON income_entry (ledger, time_ms, income_type, transaction_id);
CREATE TABLE IF NOT EXISTS income_coverage (
    ledger TEXT NOT NULL, start_ms INTEGER NOT NULL, end_ms INTEGER NOT NULL,
    PRIMARY KEY (ledger, start_ms)
);
CREATE TABLE IF NOT EXISTS income_sync (
    ledger TEXT PRIMARY KEY, last_sync_ms INTEGER, cursor_ms INTEGER,
    revision INTEGER NOT NULL DEFAULT 0
);
"""


def setup(path):
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    if os.name != "nt":
        Path(path).chmod(0o600)
    # This is the OMS database. Leave its user_version under OMS ownership.
    with closing(sqlite3.connect(path, timeout=2)) as db:
        db.executescript(SCHEMA)


def duration_config(cfg):
    defaults = {"initial_days": 7, "interval_seconds": 60, "overlap_seconds": 3600}
    limits = {"initial_days": (1, 89), "interval_seconds": (15, 3600),
              "overlap_seconds": (60, 86400)}
    supplied = cfg.get("income_history", {})
    if not isinstance(supplied, dict) or supplied.keys() - defaults.keys():
        raise ValueError("INVALID_INCOME_CONFIGURATION")
    result = defaults | supplied
    if any(type(value) is not int or not limits[name][0] <= value <= limits[name][1]
           for name, value in result.items()):
        raise ValueError("INVALID_INCOME_CONFIGURATION")
    return result


class IncomeLedger:
    def __init__(self, path, gateway, api_key, fetch, online, log, cfg=None, *, source=MARKET,
                 account=ACCOUNT, parse=parse_income, scanner=scan, products=(), types=None, retention=None):
        self.path = path
        self.gateway = gateway
        self.identity = f"{gateway}:{source}:{hashlib.sha256(api_key.encode()).hexdigest()}"
        self.source, self.account, self.parse, self.scanner = source, account, parse, scanner
        self.products, self.types = products, types
        self.retention = retention or retention_floor
        self.fetch = fetch
        self.online = online
        self.log = log
        self.config = duration_config(cfg or {})
        self.stopped = Event()
        self.wake = Event()
        self.lock = Lock()
        self.pending = None
        self.sync_state = "initializing"
        self.error = None
        self.thread = Thread(target=self.run, name=f"income-{gateway}", daemon=True)

    def close(self):
        self.stopped.set()
        self.wake.set()
        if self.thread.ident is not None:
            self.thread.join(timeout=2)

    def coverage(self, db):
        return db.execute("SELECT start_ms,end_ms FROM income_coverage WHERE ledger=? ORDER BY start_ms",
                          (self.identity,)).fetchall()

    def sync_info(self, db):
        return db.execute("SELECT last_sync_ms,cursor_ms,revision FROM income_sync WHERE ledger=?",
                          (self.identity,)).fetchone() or (None, None, 0)

    def save(self, db, start, end, raw, complete):
        batch = [item for row in raw for item in [self.parse(self.gateway, row)] if item is not None]
        changes = db.total_changes
        with db:
            for row in batch:
                db.execute("""INSERT INTO income_entry VALUES (?,?,?,?,?,?,?)
                    ON CONFLICT(ledger,income_type,transaction_id) DO UPDATE SET
                    time_ms=excluded.time_ms,contract=excluded.contract,asset=excluded.asset,payload=excluded.payload
                    WHERE income_entry.payload != excluded.payload""",
                           (self.identity, row.income_type, row.transaction_id, row.time_ms,
                            row.vt_symbol, row.asset, row.payload()))
            changed = db.total_changes != changes
            if complete:
                coverage = intervals(self.coverage(db) + [(start, end)])
                db.execute("DELETE FROM income_coverage WHERE ledger=?", (self.identity,))
                db.executemany("INSERT INTO income_coverage VALUES (?,?,?)",
                               ((self.identity, a, b) for a, b in coverage))
            db.execute("""INSERT INTO income_sync VALUES (?,?,?,?)
                ON CONFLICT(ledger) DO UPDATE SET revision=revision+excluded.revision,
                last_sync_ms=COALESCE(excluded.last_sync_ms,last_sync_ms),
                cursor_ms=MAX(COALESCE(cursor_ms,0),COALESCE(excluded.cursor_ms,0))""",
                       (self.identity, now_ms() if complete else None, end if complete else None, int(changed)))

    def sync(self, db, start, end):
        complete = True
        for left, right, rows, confirmed in self.scanner(self._paced_fetch, start, end):
            if self.stopped.is_set():
                return False
            self.save(db, left, right, rows, confirmed)
            complete &= confirmed
        return complete

    def _paced_fetch(self, *args):
        if self.stopped.wait(1) or not self.online():
            raise IncomeError("INCOME_OFFLINE")
        return self.fetch(*args)

    def schedule(self, start, end):
        with self.lock:
            if self.pending is not None:
                start, end = min(start, self.pending[0]), max(end, self.pending[1])
            self.pending = (start, end)
            self.wake.set()

    def run(self):
        try:
            setup(self.path)
            with closing(sqlite3.connect(self.path, timeout=2)) as db:
                while not self.stopped.is_set():
                    self.wake.clear()
                    delay = self.config["interval_seconds"]
                    if self.online():
                        with self.lock:
                            requested, self.pending = self.pending, None
                        try:
                            now = now_ms()
                            cutoff = self.retention(now)
                            _, cursor, _ = self.sync_info(db)
                            start = max(cutoff, now - self.config["initial_days"] * DAY
                                        if not cursor else min(now, cursor) - self.config["overlap_seconds"] * 1000)
                            self.sync_state = "syncing"
                            complete = True
                            for left in range(start, now, 7 * DAY):
                                complete &= self.sync(db, left, min(now, left + 7 * DAY))
                            if requested:
                                for a, b in gaps(max(requested[0], cutoff), min(requested[1], now), self.coverage(db)):
                                    for left in range(a, b, 7 * DAY):
                                        complete &= self.sync(db, left, min(b, left + 7 * DAY))
                            self.sync_state = "ready" if complete else "incomplete"
                            self.error = None if complete else "INCOME_SATURATED_MILLISECOND"
                        except (IncomeError, sqlite3.Error) as exc:
                            self.sync_state = "failed"
                            self.error = str(exc) if isinstance(exc, IncomeError) else "INCOME_STORAGE_ERROR"
                            self.log.warning("Income sync gateway={} source={} status={}", self.gateway, self.source, self.error)
                            delay = max(delay, getattr(exc, "cooldown", 0))
                            if delay > self.config["interval_seconds"]:
                                self.stopped.wait(delay)
                                continue
                    else:
                        self.sync_state = "offline"
                        delay = min(delay, 5)
                    self.wake.wait(delay)
        except (OSError, sqlite3.Error):
            self.sync_state = "failed"
            self.error = "INCOME_STORAGE_ERROR"
            self.log.warning("Income storage unavailable gateway={}", self.gateway)

    def query(self, filters):
        return query_ledgers([self], filters)


def public_income(row):
    original = row.get("original_income_type") or row["income_type"]
    normalized = row["income_type"]
    aliases = {"COMMISSION_REBATE": "REBATE", "REFERRAL_KICKBACK": "REBATE",
               "BORROW_INTEREST": "INTEREST_EXPENSE"}
    return row | {"original_income_type": original, "income_type": aliases.get(
        normalized, normalized if normalized in TAXONOMY else "OTHER"
    )}


def covers_query(ledger, query):
    if query["product_type"] and query["product_type"] not in ledger.products:
        return False
    if query["product_id"]:
        if not ledger.products or query["product_id"] == "BFUSD" and "BFUSD" not in ledger.products:
            return False
        if query["product_id"] != "BFUSD" and ledger.products == ("BFUSD",):
            return False
    if query["contract"] and ledger.source != MARKET:
        return False
    if query["income_type"] in TAXONOMY and ledger.types is not None and query["income_type"] not in ledger.types:
        return False
    return True


def daily_key(row):
    return (row["gateway_name"], row["source_account"], row["datetime"][:10], row["asset"], Decimal(row["amount"]))


def query_ledgers(ledgers, filters):
    """A single gateway may have several sources with independent coverage."""
    if not ledgers or any(ledger.gateway != ledgers[0].gateway for ledger in ledgers):
        raise ValueError("INVALID_INCOME_GATEWAYS")
    gateway = ledgers[0].gateway
    query, offset, expected, fingerprint = query_parameters(filters)
    account = query["account"]
    if account is not None:
        ledgers = [ledger for ledger in ledgers if account in (ledger.account, f"{ledger.gateway}.{ledger.account}")]
        if not ledgers:
            raise ValueError("INCOME_ACCOUNT_UNAVAILABLE")
    ledgers = sorted((ledger for ledger in ledgers if covers_query(ledger, query)), key=lambda ledger: ledger.identity)
    start, end = query["start"], query["end"]
    result = {"ok": True, "gateway": gateway, "start": iso(start), "end_exclusive": iso(end)}
    if not ledgers:
        return result | {"ok": False, "error": "INCOME_SCOPE_UNSUPPORTED", "complete_in_scope": False}
    path = Path(ledgers[0].path)
    fingerprint = hashlib.sha256(json.dumps(
        [[ledger.identity for ledger in ledgers], [gateway], fingerprint], separators=(",", ":")
    ).encode()).hexdigest()
    sources = []
    rows = []
    ranges = []
    now = now_ms()
    if path.exists():
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            db.execute("BEGIN")
            revisions = 0
            for ledger in ledgers:
                coverage = ledger.coverage(db)
                last, _, revision = ledger.sync_info(db)
                revisions += revision
                ranges.append(coverage)
                missing = list(gaps(start, end, coverage))
                overlap = [(a, b) for a, b in coverage if a < end and b > start]
                has_rows = db.execute(
                    "SELECT 1 FROM income_entry WHERE ledger=? AND time_ms>=? AND time_ms<? LIMIT 1",
                    (ledger.identity, start, end),
                ).fetchone() is not None
                available = bool(overlap or has_rows)
                state = "unavailable"
                if available:
                    state = "live" if ledger.online() and ledger.sync_state not in {"offline", "failed"} else "cached"
                sources.append({
                    "gateway": ledger.gateway, "source_account": ledger.account, "source": ledger.source,
                    "data_state": state, "sync_state": ledger.sync_state, "sync_error": ledger.error,
                    "last_sync_at": iso(last), "complete_in_scope": not missing,
                    "coverage_start": iso(coverage[0][0]) if coverage else None,
                    "coverage_end": iso(coverage[-1][1]) if coverage else None,
                    "coverage_intervals": format_ranges(overlap), "missing_intervals": format_ranges(missing),
                })
                for left, right in missing:
                    a, b = max(left, ledger.retention(now)), min(right, now)
                    if a < b and a < now - 2 * ledger.config["interval_seconds"] * 1000:
                        ledger.schedule(a, b)
            if expected is not None and expected != [revisions, fingerprint]:
                raise ValueError("INVALID_OR_STALE_CURSOR")
            ids = [ledger.identity for ledger in ledgers]
            marks = ",".join("?" for _ in ids)
            # Recognize only the documented daily BFUSD payout. Campaigns and unrelated
            # rewards never match, even if posted with the same currency and amount.
            mirror = {
                daily_key(row) for (raw,) in db.execute(
                    f"""SELECT payload FROM income_entry WHERE ledger IN ({marks})
                    AND time_ms>=? AND time_ms<?
                    AND json_extract(payload,'$.extra.bfusd_daily_role')='credit'""",
                    (*ids, start - DAY, end + DAY),
                ) if (row := json.loads(raw))
            }
            where = [f"ledger IN ({marks})", "time_ms>=?", "time_ms<?"]
            args = [*ids, start, end]
            for key, field in (("contract", "contract"), ("asset", "asset")):
                if query[key] is not None:
                    where.append(f"{field}=?")
                    args.append(query[key])
            data = db.execute(
                f"SELECT payload FROM income_entry WHERE {' AND '.join(where)} "
                "ORDER BY time_ms,ledger,income_type,transaction_id", args
            )
            def matching():
                for (raw,) in data:
                    row = public_income(json.loads(raw))
                    if row["extra"].get("bfusd_daily_role") == "product" and daily_key(row) in mirror:
                        continue
                    if query["income_type"] not in (None, row["income_type"], row["original_income_type"]):
                        continue
                    if any(query[key] not in (None, row.get(key)) for key in (
                        "original_income_type", "product_type", "product_id",
                    )):
                        continue
                    yield row

            rows = list(islice(matching(), offset, offset + query["limit"] + 1))
    else:
        revisions = 0
        if expected is not None:
            raise ValueError("INVALID_OR_STALE_CURSOR")
        for ledger in ledgers:
            sources.append({"gateway": ledger.gateway, "source_account": ledger.account, "source": ledger.source,
                            "data_state": "unavailable", "sync_state": ledger.sync_state,
                            "sync_error": ledger.error, "complete_in_scope": False})
    common = common_coverage(ranges) if len(ranges) == len(sources) else []
    states = {source["data_state"] for source in sources}
    state = "partial" if len(states) > 1 else next(iter(states), "unavailable")
    result.update(
        data_state=state, complete_in_scope=bool(sources) and all(s["complete_in_scope"] for s in sources),
        coverage_start=iso(common[0][0]) if common else None, coverage_end=iso(common[-1][1]) if common else None,
        coverage_intervals=format_ranges((a, b) for a, b in common if a < end and b > start),
        missing_intervals=format_ranges(gaps(start, end, common)), sources=sources,
        last_sync_at=min((s["last_sync_at"] for s in sources), default=None)
        if sources and all(s.get("last_sync_at") for s in sources) else None,
        sync_state=sources[0]["sync_state"] if len(sources) == 1 else "multiple_sources",
        sync_error=next((s["sync_error"] for s in sources if s.get("sync_error")), None),
    )
    cursor = encode_cursor([start, end, offset + query["limit"], revisions, fingerprint]) if len(rows) > query["limit"] else None
    return result | {"items": rows[:query["limit"]], "next_cursor": cursor}


def format_ranges(ranges):
    return [{"start": iso(a), "end_exclusive": iso(b)} for a, b in ranges]


def common_coverage(ranges):
    if not ranges:
        return []
    common = ranges[0]
    for other in ranges[1:]:
        common = intervals((max(a, c), min(b, d)) for a, b in common for c, d in other if a < d and c < b)
    return common


def encode_cursor(data):
    return base64.urlsafe_b64encode(json.dumps(data, separators=(",", ":")).encode()).decode()


def query_parameters(filters):
    def parse(value):
        date = datetime.fromisoformat(value)
        if date.utcoffset() is None:
            raise ValueError
        return epoch_millis(date, round_up=True)

    try:
        filter_keys = ("account", "contract", "income_type", "asset", "product_type", "product_id", "original_income_type")
        if not isinstance(filters, dict) or filters.keys() - {
            *filter_keys, "start", "end", "limit", "cursor",
        }:
            raise ValueError
        result = {key: filters.get(key) for key in filter_keys}
        if any(value is not None and (not isinstance(value, str) or not 0 < len(value) <= 100)
               for value in result.values()):
            raise ValueError
        token = filters.get("cursor")
        expected = None
        offset = 0
        now = now_ms()
        if token:
            if not isinstance(token, str) or len(token) > 256:
                raise ValueError
            start, end, offset, revision, digest = json.loads(base64.b64decode(token, altchars=b"-_", validate=True))
            if not all(type(value) is int for value in (start, end, offset, revision)) or not 0 <= offset <= 10**9:
                raise ValueError
            expected = [revision, digest]
            if ((filters.get("start") is not None and parse(filters["start"]) != start)
                    or (filters.get("end") is not None and parse(filters["end"]) != end)):
                raise ValueError
        else:
            end = parse(filters["end"]) if filters.get("end") is not None else now
            start = parse(filters["start"]) if filters.get("start") is not None else end - DAY
        limit = filters.get("limit", 100)
        if type(limit) is not int or not 1 <= limit <= 200 or not 0 <= start < end or start > now + DAY or end-start > 366*DAY:
            raise ValueError
        if result["contract"] is not None and not result["contract"].endswith("_BINANCE.GLOBAL"):
            raise ValueError
        fingerprint = hashlib.sha256(json.dumps([result, start, end], sort_keys=True).encode()).hexdigest()
        return result | {"start": start, "end": end, "limit": limit}, offset, expected, fingerprint
    except (ValueError, TypeError, OverflowError):
        raise ValueError("INVALID_OR_STALE_CURSOR" if isinstance(filters, dict) and filters.get("cursor")
                         else "INVALID_INCOME_QUERY") from None
