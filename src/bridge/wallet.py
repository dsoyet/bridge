"""Whole-wallet valuations, independent of trading account snapshots."""

import re
from datetime import datetime, timezone
from decimal import Decimal

from .binance_income import signed_get


def wallet_balances(rest, quote_asset):
    valid = isinstance(quote_asset, str) and re.fullmatch("[A-Z0-9]{1,20}", quote_asset)
    result = dict(ok=False, quote_asset=quote_asset if valid else None, wallets=[], total=None)
    if not valid:
        result["error"] = "INVALID_QUOTE_ASSET"
    elif rest is None or not rest.active:
        result["error"] = "BINANCE_SPOT_OFFLINE"
    else:
        try:
            rows = signed_get(rest, "/sapi/v1/asset/wallet/balance", {"quoteAsset": quote_asset}, timeout=4)
            if not isinstance(rows, list) or not rows:
                raise ValueError
            wallets = {}
            for row in rows:
                name, active = row["walletName"], row["activate"]
                value = Decimal(str(row["balance"]))
                if (
                    not isinstance(name, str)
                    or not name
                    or name in wallets
                    or type(active) is not bool
                    or not value.is_finite()
                ):
                    raise ValueError
                wallets[name] = dict(name=name, enabled=active, balance=str(value))
            total = sum(Decimal(w["balance"]) for w in wallets.values())
            result.update(ok=True, wallets=list(wallets.values()), total=str(total))
        except Exception:
            result["error"] = "WALLET_QUERY_FAILED"
    return dict(result, queried_at=datetime.now(timezone.utc).isoformat())
