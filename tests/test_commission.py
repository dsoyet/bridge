from types import SimpleNamespace

import pytest

from bridge.commission import FIELDS, CommissionQuery


def setup_query():
    api = SimpleNamespace(login_status=True, userid="user", brokerid="b", reqid=7)
    query = CommissionQuery(api)
    contract = SimpleNamespace(symbol="a2705", vt_symbol="a2705.DCE", gateway_name="ctp")

    def fetch():
        return query.fetch("ctp", "A2705.DCE", lambda s: contract if s == contract.vt_symbol
                           else None, lambda f: f(), timeout=0.05)

    return api, query, fetch


def test_product_and_exact():
    api, query, fetch = setup_query()

    def issue(payload, reqid):
        assert payload["InstrumentID"] == "a2705"
        assert reqid == 8
        cb = api.onRspQryInstrumentCommissionRate
        cb({}, {"ErrorID": 1}, 7, True)
        cb(dict.fromkeys(FIELDS, 6e-8) | {"InstrumentID": "a"}, {}, reqid, False)
        cb({}, {}, reqid, True)
        return 0

    api.reqQryInstrumentCommissionRate = issue
    assert fetch()["OpenRatioByMoney"] == 0.00000006
    assert query.pending is None


@pytest.mark.parametrize("row,error,code", [
    ({}, {}, "NOT_FOUND"),
    ({"InstrumentID": "a"}, {}, "INVALID_RESPONSE"),
    ({"InstrumentID": "a2706"}, {}, "NOT_FOUND"),
    ({}, {"ErrorID": 3}, "REJECTED"),
])
def test_invalid(row, error, code):
    api, query, fetch = setup_query()

    def issue(payload, reqid):
        query.receive(row, error, reqid, True)
        return 0

    api.reqQryInstrumentCommissionRate = issue
    with pytest.raises(RuntimeError, match=code):
        fetch()


@pytest.mark.parametrize("result,code", [(0, "TIMEOUT"), (-2, "RATE_LIMIT"), (-3, "RATE_LIMIT")])
def test_timeout(result, code):
    api, query, fetch = setup_query()
    api.reqQryInstrumentCommissionRate = lambda *args: result
    with pytest.raises(RuntimeError, match=code):
        fetch()
    query.receive({}, {}, 8, True)
    assert query.pending is None
