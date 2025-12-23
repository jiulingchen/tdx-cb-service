from __future__ import annotations

from abc import ABC, abstractmethod
from typing import List, Optional
from app.domains.cb.entities.convertible_bond import ConvertibleBond, ConvertibleBondBar, ConvertibleBondInfo


class ConvertibleBondRepository(ABC):
    """可转债仓储接口"""

    @abstractmethod
    async def get_cb_quote(self, symbol: str, market: str) -> Optional[ConvertibleBond]:
        """获取可转债实时报价"""
        pass

    @abstractmethod
    async def get_cb_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ConvertibleBondBar]:
        """获取可转债K线数据"""
        pass

    @abstractmethod
    async def get_cb_info(self, symbol: str, market: str) -> Optional[ConvertibleBondInfo]:
        """获取可转债基本信息"""
        pass

    @abstractmethod
    async def list_convertible_bonds(self, market: str, limit: Optional[int] = None) -> List[ConvertibleBondInfo]:
        """获取可转债列表"""
        pass