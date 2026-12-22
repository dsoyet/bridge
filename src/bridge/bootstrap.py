"""Must run before importing vn.py or its gateways."""

import os
from pathlib import Path


def prepare(root):
    root = Path(root).resolve()
    (root / ".vntrader").mkdir(parents=True, exist_ok=True)
    os.chdir(root)
    # Embedded test/client processes may have already imported vn.py.
    import sys

    module = sys.modules.get("vnpy.trader.utility")
    if module:
        module.TRADER_DIR = root
        module.TEMP_DIR = root / ".vntrader"
