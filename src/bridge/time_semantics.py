"""Normalize known native timestamps on RPC copies, preserving the OMS records."""

from copy import copy
from datetime import datetime, timedelta, timezone

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def utc_time(value, source_zone=None, *, observed_at=None):
    if value is None:
        return None
    if value.utcoffset() is not None:
        return value.astimezone(timezone.utc)
    if source_zone is None:
        return None
    candidates = set()
    for fold in (0, 1):
        instant = value.replace(tzinfo=source_zone, fold=fold).astimezone(timezone.utc)
        if instant.astimezone(source_zone).replace(tzinfo=None) == value:
            candidates.add(instant)
    if len(candidates) == 1:
        return candidates.pop()
    if observed_at is not None:
        # The vendor's localtime is set immediately before emitting this tick.
        nearby = [instant for instant in candidates if abs(instant - observed_at) < timedelta(seconds=5)]
        if len(nearby) == 1:
            return nearby[0]
    return None


def epoch_millis(value, *, round_up=False):
    if value.utcoffset() is None:
        raise ValueError("Timestamp requires an explicit timezone")
    delta = value - EPOCH
    micros = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    return (micros + (999 if round_up else 0)) // 1000


def rpc_record(value, local_zone=None):
    from vnpy.trader.object import BarData, LogData, OrderData, QuoteData, TickData, TradeData

    if not isinstance(value, (TickData, BarData, OrderData, TradeData, QuoteData, LogData)):
        return value
    result = copy(value)
    if isinstance(value, LogData):
        result.time = utc_time(value.time, local_zone)
        return result
    result.datetime = utc_time(value.datetime)
    if isinstance(value, TickData):
        result.localtime = getattr(value, "_rpc_localtime_utc", utc_time(value.localtime))
        for field in ("_rpc_localtime_utc", "_market_observed", "_market_quote_update", "_market_quote_source"):
            result.__dict__.pop(field, None)
        if isinstance(value.extra, dict) and isinstance(value.extra.get("bar"), BarData):
            result.extra = {**value.extra, "bar": rpc_record(value.extra["bar"])}
    return result
