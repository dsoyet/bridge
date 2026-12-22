"""Watch one simulated quote. No execution access required."""

from threading import Event

from bridge import Client

received = Event()


def watch(event):
    if event.type == "eTick." and event.data.gateway_name == "SIM":
        print(event.data.vt_symbol, event.data.last_price)
        received.set()


with Client("demo", "config.example.toml", on_event=watch) as client:
    assert client.gateways()["SIM"]["kind"] == "mock"
    client.subscribe("SIM", "TEST.LOCAL")
    print(client.quote("SIM", "TEST.LOCAL"))
    received.wait(2)
