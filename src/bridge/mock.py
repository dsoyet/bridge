"""Explicit test gateway, no broker/network access and no real account keys."""

from datetime import datetime, timezone

from vnpy.trader.gateway import BaseGateway
from vnpy.trader.constant import Exchange, Product, Direction, Status
from vnpy.trader.object import (
    AccountData,
    ContractData,
    PositionData,
    TickData,
    TradeData,
)


class MockGateway(BaseGateway):
    default_name = "MOCK"
    default_setting = {}
    exchanges = [Exchange.LOCAL]

    def __init__(self, event_engine, gateway_name):
        super().__init__(event_engine, gateway_name)
        self.subscriptions = []
        self.requests = []
        self.cancels = []
        self.active = {}

    @staticmethod
    def validate_order(req, contract):
        from decimal import Decimal
        from vnpy.trader.constant import Offset

        step = Decimal(str(contract.pricetick))
        price = Decimal(str(req.price))
        if step <= 0 or price % step or Decimal(str(float(price))) != price:
            raise ValueError("INVALID_PRICE_TICK")
        if (
            req.volume % 1
            or req.volume < contract.min_volume
            or req.volume > 2147483647
            or (contract.max_volume and req.volume > contract.max_volume)
        ):
            raise ValueError("INVALID_VOLUME")
        if req.offset not in (Offset.OPEN, Offset.CLOSE):
            raise ValueError("EXPLICIT_CLOSE_OFFSET_REQUIRED")

    def connect(self, setting):
        if setting.get("fail"):
            raise RuntimeError("MOCK_CONNECTION_FAILURE")
        self.fill = setting.get("fill", True)
        self.on_account(AccountData(accountid="USD", balance=10000, gateway_name=self.gateway_name))
        symbol = setting.get("symbol", self.gateway_name + "_SYMBOL")
        self.on_contract(
            ContractData(
                symbol=symbol,
                exchange=Exchange.LOCAL,
                name=symbol,
                product=Product.FUTURES,
                size=10,
                pricetick=1,
                gateway_name=self.gateway_name,
            )
        )
        if not setting.get("empty"):
            self.on_position(
                PositionData(
                    symbol=symbol,
                    exchange=Exchange.LOCAL,
                    direction=Direction.LONG,
                    volume=1,
                    gateway_name=self.gateway_name,
                )
            )

    def subscribe(self, req):
        self.subscriptions.append(req)
        self.on_tick(
            TickData(
                symbol=req.symbol,
                exchange=req.exchange,
                datetime=datetime.now(timezone.utc),
                last_price=100,
                gateway_name=self.gateway_name,
            )
        )

    def unsubscribe(self, req):
        self.subscriptions.remove(req)

    def send_order(self, req):
        self.requests.append(req)
        order = req.create_order_data(req.reference or "same.id", self.gateway_name)
        if not self.fill:
            order.status = Status.NOTTRADED
            self.on_order(order)
            self.active[order.orderid] = order
            return order.vt_orderid
        order.traded = req.volume
        order.status = Status.ALLTRADED
        self.on_order(order)
        self.on_trade(
            TradeData(
                symbol=req.symbol,
                exchange=req.exchange,
                orderid=order.orderid,
                tradeid=order.orderid,
                direction=req.direction,
                volume=req.volume,
                price=req.price,
                gateway_name=self.gateway_name,
            )
        )
        return order.vt_orderid

    def cancel_order(self, req):
        self.cancels.append(req)
        from copy import copy

        order = copy(self.active.pop(req.orderid))
        order.status = Status.CANCELLED
        self.on_order(order)

    def query_account(self):
        pass

    def query_position(self):
        pass

    def close(self):
        pass
