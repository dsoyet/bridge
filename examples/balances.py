"""Run with the unmodified mock config.example.toml from the project root."""

from bridge import Client

with Client("demo", "config.example.toml") as client:
    assert client.gateways()["SIM"]["kind"] == "mock"
    print(client.get_accounts("SIM"))
    print(client.get_positions("SIM"))
