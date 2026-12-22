from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import sqlite3
from types import SimpleNamespace

import pytest

from bridge.income import (
    IncomeError,
    IncomeLedger,
    gaps,
    parse_income,
    scan,
    setup,
)


def entry(stamp, ident=1, category="FUNDING_FEE", asset="USDT", amount="0.10", symbol="ETHUSDT"):
    return {
        "time": stamp,
        "tranId": ident,
        "incomeType": category,
        "asset": asset,
        "income": amount,
        "symbol": symbol,
        "tradeId": "",
        "info": "",
    }


def test_decimal_and_unknown_type_without_symbol_or_trade():
    row = parse_income("TEST", entry(100, category="NEW_KIND", amount="-0.00000001", symbol=""))
    assert row.amount == Decimal("-0.00000001")
    assert row.symbol is row.trade_id is row.vt_symbol is None
    assert row.income_type == "NEW_KIND"
    assert parse_income("TEST", entry(100, symbol="BTCUSDT_261225")).vt_symbol == "BTCUSDT_261225_BINANCE.GLOBAL"
    with pytest.raises(IncomeError):
        parse_income("TEST", entry(100, amount="NaN"))


def test_split_inclusive_upstream_handles_ties_and_keeps_saturation():
    rows = [entry(1, 1), entry(2, 2), entry(2, 3), entry(3, 4)]

    def fetch(start, end, limit):
        return [r for r in rows if start <= r["time"] <= end][:limit]

    pieces = list(scan(fetch, 1, 4, limit=2))
    assert [row["tranId"] for _, _, batch, _ in pieces for row in batch] == [1, 2, 3, 4]
    assert (2, 3, rows[1:3], False) in pieces
    with pytest.raises(IncomeError, match="INCOME_MALFORMED_RESPONSE"):
        list(scan(lambda *args: [entry(999)], 1, 4))


def ledger(path, key="test-key", online=True):
    return IncomeLedger(path, "PAPI", key, None, lambda: online, SimpleNamespace(warning=lambda *args: None))


def test_sqlite_overlap_restore_incomplete_and_cursor_stability(tmp_path):
    path = tmp_path / "oms.sqlite3"
    setup(path)
    first = ledger(path)
    begin = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=2)
    start = int(begin.timestamp() * 1000)
    end = start + 30_000
    filters = dict(start=begin.isoformat(), end=(begin + timedelta(seconds=30)).isoformat(), limit=1)
    with closing(sqlite3.connect(path)) as db:
        raw = [entry(start + 1), entry(start + 1, 1, "COMMISSION", amount="-0.20")]
        first.save(db, start, end, raw, True)
        first.save(db, start, end, raw, True)
        assert db.execute("SELECT COUNT(*) FROM income_entry").fetchone() == (2,)
        data = first.query(filters)
        assert data["complete_in_scope"] and data["data_state"] == "live"
        restored = ledger(path, online=False)
        next_page = restored.query(filters | {"cursor": data["next_cursor"]})
        assert next_page["data_state"] == "cached"
        assert len(next_page["items"]) == 1 and next_page["items"] != data["items"]
        assert ledger(path, "different-key").query(filters)["data_state"] == "unavailable"
        with pytest.raises(ValueError, match="INVALID_OR_STALE_CURSOR"):
            ledger(path, "different-key").query(filters | {"cursor": data["next_cursor"]})
        first.save(db, end, end + 1, [entry(end, 3)], False)
        partial = first.query(filters | {"end": (begin + timedelta(seconds=31)).isoformat(), "limit": 10})
        assert not partial["complete_in_scope"]
        assert len(partial["items"]) == 3 and partial["missing_intervals"]
        with pytest.raises(ValueError, match="INVALID_OR_STALE_CURSOR"):
            first.query(filters | {"cursor": data["next_cursor"]})


def test_raw_amounts_keep_assets_and_transfers_separate(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    setup(path)
    source = ledger(path)
    rows = [
        entry(1, 1),
        entry(1, 2, amount="0.20"),
        entry(1, 3, "COMMISSION", amount="-0.05"),
        entry(1, 4, "TRANSFER", amount="50"),
        entry(1, 5, asset="BNB"),
    ]
    with closing(sqlite3.connect(path)) as db:
        source.save(db, 0, 1000, rows, True)
    filters = dict(start="1970-01-01T00:00:00+00:00", end="1970-01-01T00:00:01+00:00")
    raw = source.query(filters)
    assert raw["complete_in_scope"] and "groups" not in raw
    assert sorted((r["asset"], r["income_type"], Decimal(r["amount"])) for r in raw["items"]) == sorted(
        (r["asset"], r["incomeType"], Decimal(r["income"])) for r in rows
    )
    assert len(source.query(filters | {"asset": "BNB"})["items"]) == 1


def test_incremental_overlap_keeps_rows_and_does_not_advance_after_failed_fetch(tmp_path):
    path = tmp_path / "oms.sqlite3"
    setup(path)
    income = ledger(path)
    rows = [entry(100, 1), entry(199, 2), entry(200, 3)]
    income._paced_fetch = lambda start, end, limit: [row for row in rows if start <= row["time"] <= end][:limit]
    with closing(sqlite3.connect(path)) as db:
        assert income.sync(db, 0, 200)
        assert income.sync(db, 100, 300)
        assert income.coverage(db) == [(0, 300)]
        assert income.sync_info(db)[1] == 300
        assert db.execute("SELECT COUNT(*) FROM income_entry").fetchone() == (3,)
        income._paced_fetch = lambda *args: None
        with pytest.raises(IncomeError, match="INCOME_MALFORMED_RESPONSE"):
            income.sync(db, 250, 400)
        assert income.sync_info(db)[1] == 300
        assert list(gaps(200, 400, income.coverage(db))) == [(300, 400)]
        assert list(gaps(400, 200, income.coverage(db))) == []
