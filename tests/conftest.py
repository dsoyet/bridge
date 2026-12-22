import os
import socket
import tempfile
import time
from pathlib import Path

import pytest

from bridge.bootstrap import prepare

initial_cwd = Path.cwd()
prepare(Path(tempfile.mkdtemp(prefix="central-tests-native-")))
from vnpy.trader import utility  # noqa:E402

assert utility.TRADER_DIR != initial_cwd
os.chdir(initial_cwd)

from bridge.config import validate  # noqa:E402
from bridge.service import Runtime  # noqa:E402


def wait_for(predicate, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition did not become true")


def ports():
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        return tuple(f"tcp://127.0.0.1:{s.getsockname()[1]}" for s in (a, b))


def configuration(tmp_path, count=2, trading=False, native=()):
    rep, pub = ports()
    names = ["CTP_LIVE", "BINANCE_SPOT_LIVE", "BINANCE_PM_LIVE", "IB_LIVE"]
    kinds = ["ctp", "binance_spot", "binance_portfolio", "ib"]
    gateways = []
    for i in native or range(count):
        if native:
            pytest.importorskip(
                ("vnpy_ctp", "vnpy_binance", "vnpy_binance", "vnpy_ib")[i], exc_type=ModuleNotFoundError
            )
        gateways.append(
            dict(
                name=names[i],
                kind=kinds[i] if native else "mock",
                enabled=True,
                auto_connect=not native,
                setting={"symbol": names[i] + "_SYMBOL"},
            )
        )
    data = dict(
        name="test",
        runtime=str(tmp_path / "runtime"),
        allow_connections=not native,
        allow_trading=trading,
        gateways=gateways,
        rpc=dict(rep=rep, pub=pub),
    )
    return validate(data, tmp_path / "server.toml")


@pytest.fixture
def runtime(tmp_path):
    server = Runtime(configuration(tmp_path))
    wait_for(lambda: len(server.main.get_all_accounts()) == 2)
    yield server
    server.close()
