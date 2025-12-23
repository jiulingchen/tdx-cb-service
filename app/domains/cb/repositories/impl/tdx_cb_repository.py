from __future__ import annotations

from typing import List, Optional
from app.domains.cb.entities.convertible_bond import ConvertibleBond, ConvertibleBondBar, ConvertibleBondInfo
from app.domains.cb.repositories.cb_repository import ConvertibleBondRepository
from app.infrastructure.provider_protocols import MarketDataProviderProtocol


class TdxConvertibleBondRepository(ConvertibleBondRepository):
    """基于TDX的可转债仓储实现"""

    def __init__(self, provider: MarketDataProviderProtocol):
        self.provider = provider

    async def get_cb_quote(self, symbol: str, market: str) -> Optional[ConvertibleBond]:
        """获取可转债实时报价"""
        try:
            data = await self.provider.get_quote(symbol, market)
            if not data:
                return None
            
            return ConvertibleBond(
                symbol=data.get("code", symbol),
                market=market,
                name=data.get("name"),
                last_price=float(data.get("price", 0)),
                open_price=float(data.get("open", 0)),
                high_price=float(data.get("high", 0)),
                low_price=float(data.get("low", 0)),
                pre_close_price=float(data.get("last_close", data.get("pre_close", 0))),
                volume=int(data.get("vol", 0)),
                amount=float(data.get("amount", 0)),
            )
        except Exception:
            return None

    async def get_cb_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ConvertibleBondBar]:
        """获取可转债K线数据"""
        try:
            data = await self.provider.get_k_data(symbol, market, category, limit)
            if not data:
                return []
            
            bars = []
            for item in data:
                bars.append(ConvertibleBondBar(
                    symbol=symbol,
                    market=market,
                    category=category,
                    time=item.get("datetime"),
                    open_price=float(item.get("open", 0)),
                    high_price=float(item.get("high", 0)),
                    low_price=float(item.get("low", 0)),
                    close_price=float(item.get("close", 0)),
                    volume=int(item.get("vol", 0)),
                    amount=float(item.get("amount", 0)),
                ))
            return bars
        except Exception:
            return []

    async def get_cb_info(self, symbol: str, market: str) -> Optional[ConvertibleBondInfo]:
        """获取可转债基本信息"""
        try:
            # 可转债信息通常从列表中获取，这里简化处理
            return ConvertibleBondInfo(
                symbol=symbol,
                market=market,
                name=f"可转债 {symbol}",
            )
        except Exception:
            return None

    async def list_convertible_bonds(self, market: str, limit: Optional[int] = None) -> List[ConvertibleBondInfo]:
        """获取可转债列表"""
        try:
            data = await self.provider.list_convertible_bonds(market, limit)
            if not data:
                return []
            
            bonds = []
            for item in data:
                # pytdx_provider 返回的字段是 "symbol" 而不是 "code"
                symbol = item.get("symbol") or item.get("code", "")
                bonds.append(ConvertibleBondInfo(
                    symbol=symbol,
                    market=market,
                    name=item.get("name"),
                    issuer=item.get("issuer"),
                    issue_date=item.get("issue_date"),
                    maturity_date=item.get("maturity_date"),
                    face_value=float(item.get("face_value", 100)),
                    coupon_rate=float(item.get("coupon_rate", 0)),
                    conversion_price=float(item.get("conversion_price", 0)),
                ))
            return bonds
        except Exception:
            return []