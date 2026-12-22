"""Dedicated one-request JSON channel. No method registration on vn.py or MCP."""

import json
import socketserver
import os
from threading import Thread

from .orders import Orders, canonical


class ExecutionListener:
    """Use the existing order RPC envelope on the private execution socket only."""

    def __init__(self, runtime, config):
        engine = Orders(runtime)

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                if self.client_address[0] != config["source"]:
                    return
                self.request.settimeout(8)
                try:
                    raw = self.rfile.readline(32769)
                    if len(raw) > 32768 or not raw.endswith(b"\n"):
                        return
                    request = json.loads(raw)
                    if request["instance"] != runtime.cfg["name"]:
                        raise ValueError("INSTANCE_MISMATCH")
                    result = engine.route(request["method"], *request["args"])
                except (
                    ValueError,
                    PermissionError,
                    TypeError,
                    KeyError,
                    ArithmeticError,
                    RuntimeError,
                    StopIteration,
                ) as exc:
                    result = {"state": "REJECTED", "code": engine.error_code(exc)}
                self.wfile.write((canonical(result) + "\n").encode())

        class Listener(socketserver.TCPServer):
            allow_reuse_address = os.name == "posix"

        self.server = Listener((config["host"], config["port"]), Handler)
        self.thread = Thread(target=self.server.serve_forever, daemon=True, name="execution-rpc")
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
