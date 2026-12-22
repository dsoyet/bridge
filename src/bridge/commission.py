"""CTP futures commission queries. Only the RPC worker waits for responses."""
import math
import re
from datetime import UTC, datetime
from threading import Event, Lock
from time import monotonic, sleep

FIELDS = tuple(side + "RatioBy" + unit for side in ("Open", "Close", "CloseToday")
               for unit in ("Money", "Volume"))


class CommissionQuery:
    def __init__(self, api):
        self.api = api
        self.lock = Lock()
        self.pending = None
        self.next_query = 0.0
        api.onRspQryInstrumentCommissionRate = self.receive

    def receive(self, data, error, reqid, last):
        pending = self.pending
        if not pending or pending[0] != reqid:
            return
        _, rows, done = pending
        if error and error.get("ErrorID"):
            rows.append(None)
            done.set()
        elif not done.is_set():
            if data:
                rows.append(dict(data))
            if last:
                done.set()

    def fetch(self, gateway, vt_symbol, lookup, dispatch, timeout=4.5):
        match = re.fullmatch(r"([A-Za-z]+)([0-9]{3,4})[.]([A-Z]+)", vt_symbol or "")
        if not match:
            raise ValueError("COMMISSION_INVALID_CONTRACT")
        product, month, exchange = match.groups()
        symbol = product + month
        if not self.lock.acquire(False):
            raise RuntimeError("COMMISSION_BUSY")
        deadline = monotonic() + timeout
        api = self.api
        rows, done = [], Event()

        def issue():
            if monotonic() >= deadline:
                return "COMMISSION_TIMEOUT"
            if not api.login_status or not api.userid:
                return "COMMISSION_NOT_READY"
            variants = dict.fromkeys((symbol, symbol.lower(), symbol.upper()))
            contracts = [lookup(f"{s}.{exchange}") for s in variants]
            valid = [c for c in contracts if c and c.gateway_name == gateway]
            if len(valid) != 1:
                return "COMMISSION_INVALID_CONTRACT"
            contract = valid[0]
            account = api.userid
            api.reqid += 1
            self.pending = (api.reqid, rows, done)
            self.next_query = monotonic() + 1.05
            result = api.reqQryInstrumentCommissionRate(
                {"BrokerID": api.brokerid, "InvestorID": account,
                 "InstrumentID": contract.symbol, "ExchangeID": exchange}, api.reqid)
            if result in (-2, -3):
                self.pending = None
                return "COMMISSION_RATE_LIMIT"
            if result != 0:
                return "COMMISSION_REJECTED"
            return account, contract

        try:
            while True:
                delay = max(0, self.next_query - monotonic())
                if monotonic() + delay >= deadline:
                    raise RuntimeError("COMMISSION_RATE_LIMIT")
                sleep(delay)
                result = dispatch(issue)
                if result != "COMMISSION_RATE_LIMIT":
                    break
            if isinstance(result, str):
                raise RuntimeError(result)
            account, contract = result
            if not done.wait(max(0, deadline - monotonic())):
                raise RuntimeError("COMMISSION_TIMEOUT")
            if not api.login_status or api.userid != account:
                raise RuntimeError("COMMISSION_NOT_READY")
            if None in rows:
                raise RuntimeError("COMMISSION_REJECTED")
            for key in (symbol, product):
                matches = [r for r in rows
                           if str(r.get("InstrumentID")).lower() == key.lower()
                           and r.get("ExchangeID") in (None, "", exchange)
                           and r.get("InvestorID") in (None, "", account)
                           and r.get("BrokerID") in (None, "", api.brokerid)]
                if matches:
                    break
            if not matches:
                raise RuntimeError("COMMISSION_NOT_FOUND")
            row = matches[0]
            if len(matches) != 1 or not all(
                type(row.get(k)) in (int, float) and math.isfinite(row[k])
                and abs(row[k]) < 1e308 for k in FIELDS
            ):
                raise RuntimeError("COMMISSION_INVALID_RESPONSE")
            return {"gateway": gateway, "account": account, "vt_symbol": contract.vt_symbol,
                    "InstrumentID": row["InstrumentID"],
                    "queried_at": datetime.now(UTC).isoformat(), **{k: row[k] for k in FIELDS}}
        finally:
            self.pending = None
            self.lock.release()
