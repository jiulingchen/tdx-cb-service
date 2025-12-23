from __future__ import annotations

from typing import List, Optional
from app.domains.cb.entities.convertible_bond import ConvertibleBond, ConvertibleBondBar, ConvertibleBondInfo
from app.domains.cb.repositories.cb_repository import ConvertibleBondRepository


class ConvertibleBondService:
    """可转债应用服务"""

    def __init__(self, repository: ConvertibleBondRepository):
        self.repository = repository

    async def get_cb_quote(self, symbol: str, market: str) -> Optional[ConvertibleBond]:
        """获取可转债实时报价"""
        return await self.repository.get_cb_quote(symbol, market)

    async def get_cb_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ConvertibleBondBar]:
        """获取可转债K线数据"""
        return await self.repository.get_cb_bars(symbol, market, category, limit)

    async def get_cb_info(self, symbol: str, market: str) -> Optional[ConvertibleBondInfo]:
        """获取可转债基本信息"""
        return await self.repository.get_cb_info(symbol, market)

    async def list_convertible_bonds(self, market: str, limit: Optional[int] = None) -> List[ConvertibleBondInfo]:
        """获取可转债列表"""
        return await self.repository.list_convertible_bonds(market, limit)