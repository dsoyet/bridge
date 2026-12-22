from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from vnpy.trader.constant import Exchange
from vnpy.trader.object import OrderData, TickData

from bridge.time_semantics import epoch_millis, rpc_record, utc_time


@pytest.mark.parametrize("name", ["UTC", "Asia/Shanghai", "Asia/Singapore", "America/New_York"])
def test_utc_boundary_preserves_instant_and_raw_native_record(name):
    zone = ZoneInfo(name)
    instant = datetime(2026, 7, 6, 12, 4, 43, 123456, tzinfo=timezone.utc)
    local = instant.astimezone(zone)
    raw = TickData(gateway_name="LIVE", symbol="DEMO", exchange=Exchange.LOCAL,
                   datetime=local, localtime=local.replace(tzinfo=None))
    raw._rpc_localtime_utc = utc_time(raw.localtime, zone, observed_at=instant)
    wire = rpc_record(raw)
    assert wire.datetime.isoformat() == wire.localtime.isoformat() == instant.isoformat()
    assert raw.datetime.tzinfo is zone and raw.localtime.tzinfo is None
    assert not hasattr(wire, "_rpc_localtime_utc")


def test_new_york_overlap_uses_known_tick_observation_and_rejects_gap():
    zone = ZoneInfo("America/New_York")
    naive = datetime(2026, 11, 1, 1, 30)
    early = datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc)
    late = early + timedelta(hours=1)
    assert utc_time(naive, zone) is None
    assert utc_time(naive, zone, observed_at=early) == early
    assert utc_time(naive, zone, observed_at=late) == late
    assert utc_time(datetime(2026, 3, 8, 2, 30), zone) is None


def test_unknown_order_time_and_exact_epoch_rounding():
    native = OrderData(gateway_name="IB", symbol="DEMO", exchange=Exchange.SMART,
                       orderid="test", datetime=datetime(2026, 12, 6, 20, 44))
    wire = rpc_record(native)
    assert wire.datetime is None and native.datetime.tzinfo is None
    start = datetime(1970, 1, 1, tzinfo=timezone.utc)
    assert epoch_millis(start) == 0
    assert epoch_millis(start - timedelta(microseconds=1), round_up=True) == 0
    assert epoch_millis(start + timedelta(microseconds=1001), round_up=True) == 2
    with pytest.raises(ValueError, match="explicit timezone"):
        epoch_millis(native.datetime)
