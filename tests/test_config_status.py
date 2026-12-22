
import pytest

from bridge.config import validate
from bridge.status import Status
from conftest import configuration


@pytest.mark.parametrize(
    "change",
    [
        {"allow_trading": "false"},
        {"allow_connections": 1},
        {"rpc": {"rep": "tcp://*:4101", "pub": "tcp://127.0.0.1:4102"}},
        {
            "trusted_network": True,
            "rpc": {"rep": "tcp://8.8.8.8:4101", "pub": "tcp://127.0.0.1:4102"},
        },
        {"rpc": {"rep": "tcp://127.0.0.1:4101", "pub": "tcp://127.0.0.1:4101"}},
    ],
)
def test_reject_unsafe_or_ambiguous_config(tmp_path, change):
    cfg = configuration(tmp_path)
    cfg.update(change)
    with pytest.raises(ValueError):
        validate(cfg,tmp_path/"bad.toml")


def test_readiness_requires_query_completion_even_empty_positions():
    status = Status(
        [
            dict(name="A", kind="ctp", enabled=True),
            dict(name="B", kind="ib", enabled=False),
        ]
    )
    status.connecting("A")
    status.update("A", network=True)
    assert status.snapshot()["A"]["state"] == "NETWORK_CONNECTED"
    status.update("A", authenticated=True, account_initialized=True)
    assert status.snapshot()["A"]["state"] == "AUTHENTICATED_INITIALIZING"
    status.update("A", positions_initialized=True)
    assert status.snapshot()["A"]["state"] == "READY"
    status.disconnected("A")
    assert not status.snapshot()["A"]["positions_initialized"]
    assert status.snapshot()["B"]["state"] == "DISABLED"


def test_binance_requires_both_streams():
    status = Status([dict(name="B", kind="binance_portfolio", enabled=True)])
    status.update(
        "B",
        network=True,
        authenticated=True,
        account_initialized=True,
        positions_initialized=True,
    )
    assert status.snapshot()["B"]["state"] != "READY"
    status.update("B", market_data_connected=True, user_stream_connected=True)
    assert status.snapshot()["B"]["state"] != "READY"
    status.update("B", orders_initialized=True)
    assert status.snapshot()["B"]["state"] == "READY"


def test_metadata_update_does_not_hide_authentication_failure():
    status = Status([dict(name="A", kind="ctp", enabled=True)])
    status.connecting("A")
    status.update("A", network=True)
    status.update("A", state="AUTHENTICATION_FAILED", error_code="CTP_LOGIN_REJECTED")
    status.update("A", last_tick="old_tick")
    assert status.snapshot()["A"]["state"] == "AUTHENTICATION_FAILED"
