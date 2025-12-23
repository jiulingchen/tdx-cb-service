from __future__ import annotations

import asyncio
import json
import logging
import warnings
from datetime import datetime
from typing import List, Dict, Any, Optional

from app.core.cache.base import CacheBackend
from app.domains.cb.services.cb_service import ConvertibleBondService
from app.domains.cb.entities.convertible_bond import ConvertibleBond, ConvertibleBondBar
from app.domains.cb.repositories.impl.tdx_cb_repository import TdxConvertibleBondRepository

logger = logging.getLogger(__name__)


class ConvertibleBondViewModel:
    """可转债视图模型，基于DDD架构"""

    def __init__(self, cache: CacheBackend, service: ConvertibleBondService, akshare_provider: Optional[Any] = None) -> None:
        self.cache = cache
        self.service = service
        # 可选的 AkShare 数据源，用于 TDX 失败时的兜底
        self.akshare_provider = akshare_provider

    async def get_quote(self, symbol: str, market: str) -> Optional[ConvertibleBond]:
        """获取可转债实时报价"""
        return await self.service.get_cb_quote(symbol, market)

    async def get_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ConvertibleBondBar]:
        """获取可转债K线数据"""
        return await self.service.get_cb_bars(symbol, market, category, limit)

    async def list_convertible_bonds(self, market: str, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        获取可转债列表（HTTP 接口只读缓存，不直接访问数据源）
        """
        cache_key = f"cb:list:{market}:{limit or 'all'}"
        try:
            cached = await self.cache.get(cache_key)
            if cached is not None:
                logger.debug(f"[cb] 列表缓存命中: market={market}, limit={limit}, count={len(cached)}")
                return cached

            logger.warning(f"[cb] 列表缓存未命中，直接返回空结果以避免阻塞: market={market}, limit={limit}")
            return []
        except Exception as e:
            logger.error(f"[cb] 从缓存获取可转债列表失败: market={market}, limit={limit}, error={e}", exc_info=True)
            return []

    async def list_convertible_bonds_paged(self, market: str, page: int, size: int) -> Dict[str, Any]:
        """
        分页获取可转债列表

        优先从全量缓存切片返回，避免每次分页都访问数据源；
        缓存由后台任务刷新。
        """
        cache_key_all = f"cb:list:{market}:all"
        try:
            all_cached = await self.cache.get(cache_key_all)
            if isinstance(all_cached, list) and all_cached:
                total = len(all_cached)
                if size <= 0:
                    size = 20
                if page < 1:
                    page = 1
                start_idx = (page - 1) * size
                end_idx = start_idx + size
                page_items = all_cached[start_idx:end_idx] if start_idx < total else []
                pages = (total + size - 1) // size
                return {
                    "data": page_items,
                    "total": total,
                    "page": page,
                    "size": size,
                    "pages": pages,
                }

            logger.warning(f"[cb] 分页列表缓存未命中: market={market}, page={page}, size={size}")
            return {
                "data": [],
                "total": 0,
                "page": page,
                "size": size,
                "pages": 0,
            }
        except Exception as e:
            logger.error(f"[cb] 分页获取可转债列表失败: {e}", exc_info=True)
            return {
                "data": [],
                "total": 0,
                "page": page,
                "size": size,
                "pages": 0,
            }

    async def refresh_cb_cache(self, market: str, limit: Optional[int] = None) -> None:
        """
        后台任务使用：主动刷新可转债列表缓存（AkShare 优先，TDX 兜底）。
        确保数据完整性：当 limit=None 时，如果 AkShare 返回的数据量太少，会尝试 TDX 作为补充。
        """
        cache_key = f"cb:list:{market}:{limit or 'all'}"
        try:
            result: List[Dict[str, Any]] = []
            ak_count = 0
            tdx_count = 0

            # 1) 首选：使用 AkShare 获取可转债列表
            if self.akshare_provider is not None:
                try:
                    logger.info(f"[cb-sync] 使用 AkShare 获取可转债列表: market={market}, limit={limit}")
                    # 抑制 akshare 库的 FutureWarning（关于 pandas DataFrame concat 的警告）
                    with warnings.catch_warnings():
                        warnings.filterwarnings("ignore", category=FutureWarning, module="akshare")
                        ak_list = await asyncio.wait_for(
                            self.akshare_provider.get_convertible_bonds(market=market, limit=limit),
                            timeout=15.0  # 增加超时时间，确保数据完整性
                        )
                    if ak_list:
                        result = [
                            {
                                "symbol": item.get("symbol"),
                                "name": item.get("name"),
                                "market": item.get("market", market),
                                "conversion_price": None,
                                "premium_rate": 0.0,
                                "ytm": 0.0,
                            }
                            for item in ak_list
                        ]
                        ak_count = len(result)
                        logger.info(f"[cb-sync] AkShare 获取可转债列表成功: market={market}, count={ak_count}")
                except asyncio.TimeoutError:
                    logger.warning(f"[cb-sync] AkShare 获取可转债列表超时: market={market}, limit={limit}, timeout=15s")
                except Exception as ak_err:
                    logger.error(f"[cb-sync] AkShare 获取可转债列表失败: market={market}, error={ak_err}", exc_info=True)

            # 2) 数据完整性检查：当 limit=None（全量数据）时，如果 AkShare 返回的数据量太少，尝试 TDX 补充
            # 预期每个市场至少有50只可转债（保守估计），如果少于这个数量，认为数据可能不完整
            MIN_EXPECTED_COUNT = 50
            should_try_tdx = False
            
            if limit is None:  # 全量数据
                if ak_count == 0:
                    should_try_tdx = True
                    logger.info(f"[cb-sync] AkShare 返回空数据，尝试使用 TDX 获取可转债列表: market={market}")
                elif ak_count < MIN_EXPECTED_COUNT:
                    should_try_tdx = True
                    logger.warning(
                        f"[cb-sync] AkShare 返回数据量可能不完整: market={market}, "
                        f"count={ak_count}, expected_min={MIN_EXPECTED_COUNT}, 尝试使用 TDX 补充"
                    )
            else:  # 有限制的数据
                # 如果 AkShare 返回的数据量少于 limit，也尝试 TDX 补充
                if ak_count == 0:
                    should_try_tdx = True
                    logger.info(f"[cb-sync] AkShare 返回空数据，尝试使用 TDX 获取可转债列表: market={market}, limit={limit}")
                elif ak_count < limit:
                    should_try_tdx = True
                    logger.warning(
                        f"[cb-sync] AkShare 返回数据量不足: market={market}, "
                        f"count={ak_count}, limit={limit}, 尝试使用 TDX 补充"
                    )

            # 3) 如果 AkShare 结果为空或数据不完整，尝试使用 TDX 服务层获取（降级方案）
            if should_try_tdx:
                try:
                    logger.info(f"[cb-sync] 尝试使用 TDX 获取可转债列表: market={market}, limit={limit}")
                    bonds = await asyncio.wait_for(self.service.list_convertible_bonds(market, limit), timeout=15.0)
                    if bonds:
                        tdx_result = [
                            {
                                "symbol": bond.symbol,
                                "name": bond.name,
                                "market": market,
                                "conversion_price": getattr(bond, "conversion_price", None),
                                "premium_rate": getattr(bond, "premium_rate", 0.0),
                                "ytm": getattr(bond, "ytm", 0.0),
                            }
                            for bond in bonds
                        ]
                        tdx_count = len(tdx_result)
                        
                        # 合并数据：如果 AkShare 有数据，合并去重；如果 AkShare 为空，直接使用 TDX
                        if result:
                            # 合并去重：以 symbol 为唯一标识
                            existing_symbols = {item["symbol"] for item in result}
                            for tdx_item in tdx_result:
                                if tdx_item["symbol"] not in existing_symbols:
                                    result.append(tdx_item)
                                    existing_symbols.add(tdx_item["symbol"])
                            logger.info(
                                f"[cb-sync] TDX 补充数据完成: market={market}, "
                                f"ak_count={ak_count}, tdx_count={tdx_count}, merged_count={len(result)}"
                            )
                        else:
                            # AkShare 为空，直接使用 TDX
                            result = tdx_result
                            logger.info(f"[cb-sync] TDX 获取可转债列表成功: market={market}, count={tdx_count}")
                except asyncio.TimeoutError:
                    logger.warning(f"[cb-sync] TDX 获取可转债列表超时: market={market}, limit={limit}, timeout=15s")
                except Exception as tdx_err:
                    logger.error(f"[cb-sync] TDX 获取可转债列表失败: market={market}, error={tdx_err}", exc_info=True)

            # 4) 如果配置了 limit，则在已有结果上裁剪
            if result and limit is not None and limit > 0:
                original_count = len(result)
                result = result[: limit]
                if original_count > limit:
                    logger.debug(
                        f"[cb-sync] 数据裁剪: market={market}, "
                        f"original_count={original_count}, limit={limit}, final_count={len(result)}"
                    )

            # 4) 最后兜底：如果仍然为空，使用内置静态列表
            if not result:
                logger.warning(f"[cb-sync] 数据源返回为空，使用静态后备可转债列表: market={market}, limit={limit}")
                if market.upper() == "SH":
                    result = [
                        {"symbol": "110050", "name": "上银转债", "market": "SH"},
                        {"symbol": "113021", "name": "中信转债", "market": "SH"},
                    ]
                elif market.upper() == "SZ":
                    result = [
                        {"symbol": "123001", "name": "中鼎转2", "market": "SZ"},
                        {"symbol": "127001", "name": "首创转债", "market": "SZ"},
                    ]

            # 5) 写入缓存
            cache_ttl = 3600 if limit is None else 1800
            await self.cache.set(cache_key, result, ttl_seconds=cache_ttl)
            
            # 6) 如果 limit=None，同时更新 'all' 缓存（用于分页接口）
            if limit is None:
                cache_key_all = f"cb:list:{market}:all"
                await self.cache.set(cache_key_all, result, ttl_seconds=cache_ttl)
                logger.info(
                    f"[cb-sync] 可转债列表缓存更新完成（全量）: market={market}, "
                    f"count={len(result)}, ak_count={ak_count}, tdx_count={tdx_count}, ttl={cache_ttl}s"
                )
            else:
                logger.info(
                    f"[cb-sync] 可转债列表缓存更新完成: market={market}, limit={limit}, "
                    f"count={len(result)}, ak_count={ak_count}, tdx_count={tdx_count}, ttl={cache_ttl}s"
                )

        except Exception as e:
            logger.error(f"[cb-sync] 刷新可转债列表缓存失败: market={market}, limit={limit}, error={e}", exc_info=True)
