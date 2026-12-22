from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from vnpy.event import EventEngine
from vnpy.trader.constant import Direction, Exchange, Offset, OrderType, Status
from vnpy.trader.object import OrderRequest

from bridge.executions import ExecutionJournal
from bridge.qmt import QmtGateway, security, source_time


def test_qmt_order_uses_offset_and_keeps_broker_identifier(tmp_path):
    gateway = QmtGateway(EventEngine(), "QMT_TEST")
    gateway.account_id = "sample"
    gateway.journal = ExecutionJournal(tmp_path / "oms.sqlite3", gateway.gateway_name)
    emitted = []
    gateway.on_order = emitted.append
    row = SimpleNamespace(m_strAccountID="sample", order_sysid="0000012345", stock_code="600000.SH",
                          offset_flag=49, direction=48, order_status=50, price_type=11, price=10.3,
                          order_volume=100, traded_volume=0, order_time=None, order_remark="request")
    gateway.receive_order(row)
    gateway.receive_order(row)
    assert len(emitted) == 1
    assert emitted[0].direction == Direction.SHORT
    assert emitted[0].orderid == "SSE:0000012345"
    assert gateway.reconcile_intent("request", "submit") == ("ACCEPTED", emitted[0].vt_orderid)
    row.order_status = 54
    gateway.receive_order(row)
    assert emitted[-1].status == Status.CANCELLED
    row.order_status = 50
    gateway.receive_order(row)
    assert emitted[-1].status == Status.CANCELLED


def test_qmt_normalized_native_trade_is_deduplicated_across_ingestion_and_restart(tmp_path):
    gateway = QmtGateway(EventEngine(), "QMT_TEST")
    gateway.account_id = "sample"
    database = tmp_path / "oms.sqlite3"
    gateway.journal = ExecutionJournal(database, gateway.gateway_name)
    emitted = []
    gateway.on_trade = emitted.append
    row = SimpleNamespace(account_id="sample", order_sysid="o1", traded_id="t1", stock_code="511360.SH",
                          offset_flag=49, traded_price=114.27, traded_volume=100, traded_time="20261210114100")
    gateway.receive_trade(row, pushed=True)
    gateway.receive_trade(row)
    assert gateway.native_events == {"trade"}
    assert len(emitted) == 1
    saved = ExecutionJournal(database, "QMT_TEST").history("trades", "sample")
    assert len(saved) == 1
    assert saved[0].datetime == datetime(2026, 12, 10, 3, 41, tzinfo=timezone.utc)
    assert saved[0].source_account == "sample"
    assert saved[0].orderid == "SSE:o1"
    assert saved[0].commission is None


def test_qmt_complete_activity_replacement_keeps_history_and_does_not_fabricate_cancel(tmp_path):
    gateway = QmtGateway(EventEngine(), "QMT_TEST")
    gateway.account_id = "sample"
    gateway.journal = ExecutionJournal(tmp_path / "oms.sqlite3", gateway.gateway_name)
    row = SimpleNamespace(account_id="sample", order_sysid="o1", stock_code="600000.SH",
                          offset_flag=48, order_status=50, price_type=11, price=10,
                          order_volume=100, traded_volume=0, order_time="20261210114100", order_remark="")
    order = gateway.receive_order(row)
    journal = gateway.journal
    before_close = datetime(2026, 12, 10, 6, 59, tzinfo=timezone.utc)
    assert journal.current_orders(before_close) == []
    journal.replace_active([order], float("inf"), complete=True)
    journal.replace_active([], float("inf"), complete=False)
    assert journal.current_orders(before_close) == [order]
    assert journal.current_orders(datetime(2026, 12, 10, 7, 1, tzinfo=timezone.utc)) == []
    journal.replace_active([], float("inf"), complete=True)
    assert journal.current_orders(before_close) == []
    assert journal.history("orders", "sample")[0].status == Status.NOTTRADED


def test_qmt_rejects_fractional_shares_and_disconnected_trading():
    gateway = QmtGateway(EventEngine(), "QMT_TEST")
    gateway.contracts["511360.SH"] = SimpleNamespace(pricetick=0.001)
    request = OrderRequest("511360", Exchange.SSE, Direction.SHORT, OrderType.LIMIT,
                           Decimal("100"), Decimal("114.268"), Offset.CLOSE)
    assert gateway.prepare_order(request)["volume"] == 100
    with pytest.raises(PermissionError):
        gateway.send_order(request)
    request.volume = Decimal("100.5")
    with pytest.raises(ValueError, match="INCREMENT"):
        gateway.prepare_order(request)


def test_qmt_explicit_china_source_time_and_market():
    assert source_time("20261209150000") == datetime(2026, 12, 9, 7, tzinfo=timezone.utc)
    assert source_time(None) is None
    assert security("000001.SZ") == ("000001", Exchange.SZSE)
    assert security("920002.BJ") == ("920002", Exchange.BSE)
    with pytest.raises(ValueError):
        security("000001.HK")


def test_qmt_loads_an_unseeded_contract_without_local_order_lots_or_size_limits():
    gateway = QmtGateway(EventEngine(), "QMT_TEST")
    gateway.trader = object()
    gateway.market_online = True
    calls, seen = [], []

    def instrument(code, iscomplete):
        calls.append((code, iscomplete))
        return {"InstrumentName": "fixture", "PriceTick": 0.001} if code == "510300.SH" else None

    gateway.xtdata = SimpleNamespace(get_instrument_detail=instrument)
    gateway.claim_contract = lambda _: True
    gateway.on_contract = seen.append
    assert gateway.resolve_contract("999999.SSE") is None
    req = OrderRequest("510300", Exchange.SSE, Direction.LONG, OrderType.LIMIT,
                       Decimal("100001"), Decimal("31.001"), Offset.OPEN)
    assert gateway.prepare_order(req)["volume"] == 100001
    assert gateway.resolve_contract("510300.SSE") is seen[0]
    assert calls == [("999999.SH", True), ("510300.SH", True)]


def test_qmt_first_snapshot_establishes_market_before_first_lease():
    gateway = QmtGateway(EventEngine(), "QMT_TEST")
    ticks, states = [], []
    gateway.on_tick = ticks.append
    gateway.observe_state = lambda **value: states.append(value)
    quote = {"600000.SH": {"time": 1796796000000, "lastPrice": 10}}
    gateway.receive_quote(quote)
    assert not gateway.market_online
    assert ticks == []
    gateway.receive_quote(quote, snapshot=True)
    assert gateway.market_online
    assert ticks[0].datetime.utcoffset().total_seconds() == 0
    assert states == [{"market_data_connected": True}]
