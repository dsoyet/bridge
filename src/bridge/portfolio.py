"""Durable Portfolio recovery journal and RPC coverage evidence."""
import hashlib
import json


class Journal:
    def __init__(self, name):
        self.gateway_name = name
        self.path = None

    def save(self, records):
        if self.path:
            temporary = self.path.with_suffix(".tmp")
            temporary.write_text(json.dumps(records, ensure_ascii=False), encoding="utf-8")
            temporary.replace(self.path)

    def load(self, setting, records):
        from vnpy.trader import utility

        if setting["Server"] != "REAL":
            raise ValueError("PORTFOLIO_REAL_ENDPOINT_ONLY")

        self.path = utility.TEMP_DIR / ("portfolio-" + self.gateway_name + ".json")
        identity = hashlib.sha256(setting["API Key"].encode()).hexdigest()
        if self.path.exists():
            restored = json.loads(self.path.read_text(encoding="utf-8"))
            if restored.get("identity") != identity:
                raise ValueError("PORTFOLIO_JOURNAL_ACCOUNT_MISMATCH")
            return restored
        records["identity"] = identity
        return records


def trade_history_status(pm):
    with pm.record_lock:
        by_symbol = {}
        for symbol in sorted(pm.tracked_trade_symbols()):
            contract = pm.gateway.um_name_contract_map.get(symbol)
            if contract is None:
                continue
            count = pm.emitted_trade_counts[symbol]
            error = pm.trade_history_errors.get(symbol)
            synchronized = symbol in pm.trade_sync and not error
            state = (
                "failed"
                if error
                else ("synchronized" if count else "synchronized_empty")
                if synchronized
                else "partial"
                if count
                else "not_synchronized"
            )
            by_symbol[contract.vt_symbol] = {
                "state": state,
                "synchronized": synchronized,
                "available_count": count,
                "sync_in_progress": symbol in pm.trade_history_inflight,
                "coverage_start_ms": pm.records.get("trade_history_start_ms", {}).get(symbol),
                "last_success_at": pm.trade_history_last_sync.get(symbol),
                "error": error,
            }
        return by_symbol, sorted(pm.trade_sync - pm.trade_history_errors.keys())
