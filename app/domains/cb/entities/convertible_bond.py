from __future__ import annotations

from datetime import datetime
from typing import Optional
from dataclasses import dataclass


@dataclass
class ConvertibleBond:
    """可转债实体"""
    symbol: str
    market: str
    name: Optional[str] = None
    last_price: float = 0.0
    open_price: float = 0.0
    high_price: float = 0.0
    low_price: float = 0.0
    pre_close_price: float = 0.0
    volume: int = 0
    amount: float = 0.0
    timestamp: Optional[datetime] = None
    
    # 可转债特有属性
    conversion_price: float = 0.0  # 转股价
    conversion_ratio: float = 0.0  # 转股比例
    premium_rate: float = 0.0      # 溢价率
    ytm: float = 0.0               # 到期收益率
    remaining_years: float = 0.0   # 剩余年限

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now()


@dataclass
class ConvertibleBondBar:
    """可转债K线数据实体"""
    symbol: str
    market: str
    category: str  # 'day', '60m', etc
    time: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: int
    amount: float


@dataclass
class ConvertibleBondInfo:
    """可转债基本信息实体"""
    symbol: str
    market: str
    name: Optional[str] = None
    issuer: Optional[str] = None
    issue_date: Optional[datetime] = None
    maturity_date: Optional[datetime] = None
    face_value: float = 100.0
    coupon_rate: float = 0.0  # 票面利率
    conversion_price: float = 0.0