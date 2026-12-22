from contextlib import closing
from datetime import datetime, timedelta, timezone
from functools import partial
from decimal import Decimal
import sqlite3

import pytest

from bridge.binance_income import BFUSD_REWARDS, SOURCES, WALLET, fetch_page, parse_spot, scan_pages
from bridge.income import IncomeError, IncomeLedger, epoch_millis, query_ledgers, setup


def test_bfusd_wallet_and_product_dedup_with_independent_coverage(tmp_path):
    now = datetime.now(timezone.utc)
    date = (now - timedelta(days=1)).replace(hour=5, minute=0, second=0, microsecond=0)
    anchor = epoch_millis(date)
    utc8 = timezone(timedelta(hours=8))
    start = date.astimezone(utc8).isoformat()
    end = (date + timedelta(hours=2)).astimezone(utc8).isoformat()
    wallet_def = next(source for source in SOURCES if source.name == WALLET)
    product_def = next(source for source in SOURCES if source.name == BFUSD_REWARDS)
    path = tmp_path / "ledger.sqlite3"
    setup(path)

    def create(source):
        return IncomeLedger(
            path,
            "SPOT",
            "test-key",
            None,
            lambda: True,
            None,
            source=source.name,
            account="SPOT",
            products=source.products,
            types=source.types,
            parse=partial(parse_spot, source),
        )

    wallet, product = (create(source) for source in (wallet_def, product_def))
    pm = IncomeLedger(path, "PAPI", "test-key", None, lambda: True, None)
    assert pm.source != WALLET
    raw = [{"time": anchor - 300_000, "rewardsAmount": "0.0054794300000000001"}]
    base = {"time": anchor + 2_000, "asset": "BFUSD", "direction": 1}
    wallet_rows = [
        base | {"enInfo": "BFUSD Daily reward ", "amount": "0.0054794300000000001", "tranId": 123},
        base | {"enInfo": "Appreciation Campaign BFUSD distribution", "amount": "0.32621557", "tranId": 124},
        base | {"enInfo": "New unclassified distribution", "amount": "1", "tranId": 125},
    ]
    filters = {"start": start, "end": end}
    opened = anchor - 600_000
    closed = anchor + 7_200_000
    with closing(sqlite3.connect(path)) as db:
        product.save(db, opened, closed, raw, True)
        wallet.save(db, opened, closed, wallet_rows, True)
        create(wallet_def).save(db, opened, closed, wallet_rows, True)
        past = query_ledgers([wallet, product], filters | {"product_type": "BFUSD", "income_type": "EARN_REWARD"})
        assert past["complete_in_scope"] and len(past["sources"]) == 2
        assert sorted(Decimal(r["amount"]) for r in past["items"]) == [
            Decimal("0.0054794300000000001"),
            Decimal("0.32621557"),
        ]
        whole = query_ledgers([wallet, product], {"start": (date - timedelta(minutes=10)).isoformat(), "end": end})
        assert len(whole["items"]) == 3  # The wallet credit replaces the product mirror.
        unknown = query_ledgers([wallet, product], filters | {"income_type": "OTHER"})
        assert unknown["items"][0]["original_income_type"] == "New unclassified distribution"
        with pytest.raises(ValueError, match="INVALID_INCOME_GATEWAYS"):
            query_ledgers([wallet, product, pm], filters)
        assert not pm.query(filters)["complete_in_scope"]
        assert (
            query_ledgers([product], {"start": (date - timedelta(minutes=10)).isoformat(), "end": end})["items"][0][
                "asset"
            ]
            == "BFUSD"
        )
        pm.save(
            db,
            opened,
            closed,
            [
                dict(
                    time=anchor, symbol="ANTUSDT", tranId=1, incomeType="FUNDING_FEE", asset="USDT", income="0.13"
                ),
                dict(time=anchor, symbol="", tranId=2, incomeType="TRANSFER", asset="USDT", income="2"),
            ],
            True,
        )
        restored = query_ledgers([create(wallet_def), create(product_def)], filters)
        assert restored["complete_in_scope"] and restored["items"] == whole["items"]
        assert {row["asset"] for row in restored["items"]} == {"BFUSD"}
        assert {row["asset"] for row in pm.query(filters)["items"]} == {"USDT"}


def test_paged_scan_and_principal():
    def fetch(start, end, size, page):
        chunk = [{"time": 2}, {"time": 3}, {"time": 4}]
        return chunk[(page - 1) * size : page * size], len(chunk)

    assert list(scan_pages(fetch, 1, 5, 2)) == [(1, 5, [{"time": 2}, {"time": 3}, {"time": 4}], True)]
    with pytest.raises(IncomeError, match="COUNT_CHANGED"):
        list(scan_pages(lambda a, b, s, p: fetch(a, b, s, p) if p == 1 else ([{"time": 4}], 4), 1, 5, 2))
    purchase = next(source for source in SOURCES if source.mode == "bfusd_in")
    principal = parse_spot(
        purchase,
        "SPOT",
        dict(time=5, amount="10.5", asset="USDT", receiveAsset="BFUSD", receiveAmount="10.5", status="SUCCESS"),
    )
    assert principal.income_type == "TRANSFER" and str(principal.amount) == "-10.5"
    assert principal.extra["receiveAsset"] == "BFUSD"


def test_empty_transfer_requires_explicit_zero_total():
    source = next(source for source in SOURCES if source.transfer == "PORTFOLIO_MARGIN_MAIN")
    assert fetch_page(lambda *_: {"total": 0}, source, 0, 1, 100) == ([], 0)
    with pytest.raises(IncomeError, match="MALFORMED_RESPONSE"):
        fetch_page(lambda *_: {}, source, 0, 1, 100)
