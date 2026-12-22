"""Bounded, unsigned USD-M history for the Portfolio Margin gateway."""

from datetime import datetime, timezone
from time import monotonic

import httpx
from vnpy.trader.object import BarData
from vnpy_binance.linear_gateway import (
    INTERVAL_VT2BINANCE,
    TIMEDELTA_MAP,
    generate_datetime,
)
from .time_semantics import epoch_millis


PAGE_SIZE = 1000
MAX_BARS = 8000
QUERY_BUDGET_SECONDS = 5


def query_klines(req, gateway, client):
    contract = gateway.get_contract_by_symbol(req.symbol)
    if not contract or req.exchange != contract.exchange:
        raise ValueError("HISTORY_CONTRACT_NOT_FOUND")
    if req.interval not in INTERVAL_VT2BINANCE:
        raise ValueError("HISTORY_INTERVAL_UNSUPPORTED")
    now = datetime.now(timezone.utc)
    end = req.end if req.end is not None else now
    if req.start.utcoffset() is None or end.utcoffset() is None or req.start >= end:
        raise ValueError("HISTORY_RANGE_REQUIRES_ORDERED_TIMEZONE_AWARE_TIMES")
    step = int(TIMEDELTA_MAP[req.interval].total_seconds() * 1000)
    # Integer candle timestamps must be inside the caller's half-open range.
    cursor = epoch_millis(req.start, round_up=True)
    end_ms = epoch_millis(min(end, now), round_up=True)
    now_ms = epoch_millis(now)
    if end_ms - cursor > step * MAX_BARS:
        raise ValueError("HISTORY_RANGE_TOO_LARGE")
    deadline = monotonic() + QUERY_BUDGET_SECONDS
    bars = []
    while cursor < end_ms:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("HISTORY_UPSTREAM_TIMEOUT")
        try:
            response = client.get(
                "/fapi/v1/klines",
                params={
                    "symbol": contract.name,
                    "interval": INTERVAL_VT2BINANCE[req.interval],
                    "startTime": cursor,
                    "endTime": end_ms - 1,
                    "limit": PAGE_SIZE,
                },
                timeout=min(remaining, 3),
            )
            response.raise_for_status()
        except httpx.TimeoutException:
            raise TimeoutError("HISTORY_UPSTREAM_TIMEOUT") from None
        except httpx.HTTPError:
            raise RuntimeError("HISTORY_UPSTREAM_FAILED") from None
        try:
            rows = response.json()
            if not isinstance(rows, list) or len(rows) > PAGE_SIZE:
                raise ValueError
            for row in rows:
                opened, closed = int(row[0]), int(row[6])
                if not cursor <= opened < end_ms or closed != opened + step - 1:
                    raise ValueError
                cursor = opened + step
                if closed >= now_ms:
                    continue
                bar = BarData(
                    gateway_name=gateway.gateway_name, symbol=req.symbol,
                    exchange=req.exchange, datetime=generate_datetime(opened),
                    interval=req.interval, open_price=float(row[1]), high_price=float(row[2]),
                    low_price=float(row[3]), close_price=float(row[4]), volume=float(row[5]),
                    turnover=float(row[7]),
                )
                bar.extra = {
                    "trade_count": int(row[8]), "active_volume": float(row[9]),
                    "active_turnover": float(row[10]),
                }
                bars.append(bar)
        except (ValueError, TypeError, IndexError, KeyError, OverflowError):
            raise RuntimeError("HISTORY_MALFORMED_RESPONSE") from None
        if len(rows) < PAGE_SIZE:
            break
    return bars
