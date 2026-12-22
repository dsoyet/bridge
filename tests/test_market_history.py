from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from vnpy.trader.constant import Exchange, Interval
from vnpy.trader.object import HistoryRequest

pytest.importorskip("vnpy_binance")
httpx = pytest.importorskip("httpx")
from bridge import binance_history  # noqa: E402


@pytest.mark.parametrize("interval", [Interval.MINUTE, Interval.HOUR, Interval.DAILY])
def test_native_bars_pagination_timezone_and_closed_last_bar(monkeypatch, interval):
    monkeypatch.setattr(binance_history, "PAGE_SIZE", 2)
    offset = timezone(timedelta(hours=8))
    start = datetime(2026, 1, 2, tzinfo=offset)
    step = binance_history.TIMEDELTA_MAP[interval]
    end = start + step * 4
    period_ms = int(step.total_seconds() * 1000)
    start_ms = int(start.timestamp() * 1000)
    contract = SimpleNamespace(name="BTCUSDT", exchange=Exchange.GLOBAL)
    gateway = SimpleNamespace(gateway_name="TEST", get_contract_by_symbol=lambda name: contract)
    requests = []

    def response(request):
        assert "X-MBX-APIKEY" not in request.headers and "signature" not in str(request.url)
        params = request.url.params
        assert request.url.path == "/fapi/v1/klines"
        assert params["interval"] == binance_history.INTERVAL_VT2BINANCE[interval]
        assert int(params["endTime"]) == int(end.timestamp() * 1000) - 1
        cursor = int(params["startTime"])
        requests.append(cursor)
        rows = [
            [opened, "100", "101", "99", "100.5", "10", opened + period_ms - 1, "1005", 4, "5", "502.5"]
            for opened in range(cursor, min(cursor + 2 * period_ms, start_ms + 4 * period_ms), period_ms)
        ]
        return httpx.Response(200, json=rows)

    req = HistoryRequest("BTCUSDT_SWAP_BINANCE", Exchange.GLOBAL, start, end, interval)
    with httpx.Client(base_url="https://fapi.binance.com", transport=httpx.MockTransport(response)) as client:
        result = binance_history.query_klines(req, gateway, client)
    assert requests == [start_ms, start_ms + 2 * period_ms]
    assert len(result) == 4
    assert [bar.datetime for bar in result] == [start + step * i for i in range(4)]
    assert all(bar.gateway_name == "TEST" and bar.interval == interval for bar in result)


def test_history_empty_and_errors_are_distinct():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    req = HistoryRequest("BTCUSDT_SWAP_BINANCE", Exchange.GLOBAL, start, start + timedelta(minutes=3), Interval.MINUTE)
    contract = SimpleNamespace(name="BTCUSDT", exchange=Exchange.GLOBAL)
    gateway = SimpleNamespace(gateway_name="TEST", get_contract_by_symbol=lambda name: contract)
    for status, data, error in [(200, [], None), (429, {}, "HISTORY_UPSTREAM_FAILED"),
                                (200, {"unexpected": True}, "HISTORY_MALFORMED_RESPONSE")]:
        with httpx.Client(base_url="https://fapi.binance.com", transport=httpx.MockTransport(
            lambda request: httpx.Response(status, json=data)
        )) as client:
            if error:
                with pytest.raises(RuntimeError, match=error):
                    binance_history.query_klines(req, gateway, client)
            else:
                assert binance_history.query_klines(req, gateway, client) == []
    req.start = req.start.replace(tzinfo=None)
    with pytest.raises(ValueError, match="TIMEZONE_AWARE"):
        binance_history.query_klines(req, gateway, None)
