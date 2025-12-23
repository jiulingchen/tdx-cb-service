from __future__ import annotations

from typing import Optional, Dict, Any, List, Tuple
from datetime import datetime
import time
from fastapi import APIRouter, Depends, HTTPException, Query, status, Request
from fastapi.responses import JSONResponse

import redis.asyncio as aioredis

from app.domains.cb.viewmodels.cb_viewmodel import ConvertibleBondViewModel
from app.domains.cb.services.cb_service import ConvertibleBondService
from app.domains.cb.repositories.impl.tdx_cb_repository import TdxConvertibleBondRepository
from app.domain.models import MarketLiteral, BarsResponse, Quote
from app.middleware.sse_connection_manager import sse_connection_manager
from app.core.performance_monitor import performance_monitor

# 修复路由前缀问题
router = APIRouter(tags=["cb"])


def get_vm(request: Request) -> ConvertibleBondViewModel:
    """获取ConvertibleBondViewModel实例 - 优先复用应用启动时创建的单例"""
    # 优先使用预创建的单例实例（如果存在）
    if hasattr(request.app.state, "cb_viewmodel"):
        return request.app.state.cb_viewmodel

    # 降级方案：如果单例不存在，则创建新实例（向后兼容）
    repository = TdxConvertibleBondRepository(request.app.state.provider)
    service = ConvertibleBondService(repository)
    return ConvertibleBondViewModel(
        cache=request.app.state.cache,
        service=service,
        akshare_provider=getattr(request.app.state, "akshare_provider", None),
    )


@router.get(
    "/info",
    summary="获取可转债基本信息",
    description="根据 `symbol` 和 `market` 获取可转债的基本信息。",
)
async def get_cb_info(
    symbol: str = Query(description="可转债代码，如 `110050`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    vm: ConvertibleBondViewModel = Depends(get_vm),
) -> JSONResponse:
    from app.domains.cb.entities.convertible_bond import ConvertibleBondInfo

    try:
        info: Optional[ConvertibleBondInfo] = await vm.service.get_cb_info(symbol=symbol, market=market)
        if not info:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"无法获取 {symbol} 的基本信息",
            )

        content = {
            "symbol": info.symbol,
            "market": info.market,
            "name": info.name,
            "issuer": info.issuer,
            "issue_date": info.issue_date.isoformat() if info.issue_date else None,
            "maturity_date": info.maturity_date.isoformat() if info.maturity_date else None,
            "face_value": info.face_value,
            "coupon_rate": info.coupon_rate,
            "conversion_price": info.conversion_price,
        }
        return JSONResponse(content=content)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"获取可转债基本信息失败: {exc}",
        )


@router.get(
    "/realtime-bars",
    summary="获取可转债K线数据",
    description="根据 `symbol` 和 `market` 获取可转债的K线数据。",
)
async def get_cb_bars(
    symbol: str = Query(description="可转债代码，如 `110050`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    category: str = Query("day", description="K线周期：`day` `week` `month` `60m` 等"),
    limit: int = Query(100, ge=1, le=500, description="返回的K线条数"),
    vm: ConvertibleBondViewModel = Depends(get_vm),
) -> JSONResponse:
    try:
        bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
        if not bars:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"无法获取 {symbol} 的K线数据",
            )

        bar_items = []
        for bar in bars:
            bar_items.append(
                {
                    "symbol": bar.symbol,
                    "market": market,
                    "category": category,
                    "time": bar.time,
                    "open": bar.open_price,
                    "high": bar.high_price,
                    "low": bar.low_price,
                    "close": bar.close_price,
                    "volume": bar.volume,
                    "amount": bar.amount,
                }
            )

        response = BarsResponse(
            symbol=symbol,
            market=market,
            category=category,
            count=len(bars),
            bars=bar_items,
        )

        return JSONResponse(content=response.model_dump(mode="json"))
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"获取可转债K线数据失败: {exc}",
        )


@router.get(
    "/sse/realtime-bars",
    summary="SSE实时可转债K线",
    description="通过SSE实时推送指定可转债的K线数据。连接建立后先推送一次当前K线数据，之后每秒推送一次最新数据。",
)
async def sse_realtime_cb_bars(
    request: Request,
    symbol: str = Query(..., description="可转债代码，如 `110050`"),
    market: MarketLiteral = Query(..., description="市场：`SH` / `SZ`"),
    category: str = Query("day", description="K线周期：`day` `week` `month` `60m` 等"),
    limit: int = Query(100, ge=1, le=500, description="返回的K线条数"),
    vm: ConvertibleBondViewModel = Depends(get_vm),
):
    from fastapi.responses import StreamingResponse
    import asyncio
    import json
    import logging
    from datetime import datetime, timedelta

    logger = logging.getLogger(__name__)

    settings = getattr(request.app.state, "settings", None)
    redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")

    # SSE连接管理
    client_ip = request.client.host if request.client else "unknown"
    connection_id = f"{client_ip}_{symbol}_{market}_{category}"
    
    # 注册SSE连接
    if not await sse_connection_manager.register_connection(connection_id, client_ip):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SSE连接数已达上限，请稍后再试"
        )
    
    async def event_generator():
        redis = None
        pubsub = None
        start_time = time.time()
        try:
            # 立即推送一次当前K线数据
            try:
                bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
                bar_items: list[dict[str, Any]] = []
                for bar in bars:
                    bar_items.append(
                        {
                            "symbol": getattr(bar, "symbol", symbol),
                            "market": market,
                            "category": category,
                            "time": getattr(bar, "time", datetime.utcnow()).isoformat()
                            if isinstance(getattr(bar, "time", None), datetime)
                            else str(getattr(bar, "time", datetime.utcnow())),
                            "open": float(getattr(bar, "open_price", 0.0)),
                            "high": float(getattr(bar, "high_price", 0.0)),
                            "low": float(getattr(bar, "low_price", 0.0)),
                            "close": float(getattr(bar, "close_price", 0.0)),
                            "volume": int(getattr(bar, "volume", 0)),
                            "amount": float(getattr(bar, "amount", 0.0)),
                        }
                    )
                content = {
                    "symbol": symbol,
                    "market": market,
                    "category": category,
                    "count": len(bar_items),
                    "bars": bar_items,
                }
                yield f"data: {json.dumps(content, ensure_ascii=False)}\n\n"
            except Exception as e:
                logger.error(f"[CB-SSE] 初始K线获取失败: {e}", exc_info=True)
                err = json.dumps({"error": str(e)}, ensure_ascii=False)
                yield f"data: {err}\n\n"
                return

            # Redis Pub/Sub 订阅当前标的的 K 线通道，格式 bars:CB{market}{symbol}:{category}
            channel = f"bars:CB{market}{symbol}:{category}"
            
            # 注册订阅到数据发布服务
            data_publisher_service = getattr(request.app.state, "data_publisher_service", None)
            if data_publisher_service:
                await data_publisher_service.register_subscription(
                    channel=channel,
                    market=market,
                    symbol=symbol,
                    category=category,
                )
            
            try:
                redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
                pubsub = redis.pubsub()
                await pubsub.subscribe(channel)
            except Exception as e:
                logger.error(f"[CB-SSE] Redis subscribe failed for bars, fallback to HTTP polling: {e}")
                redis = None
                pubsub = None

            last_push = datetime.utcnow()
            fallback_interval = timedelta(seconds=0.5)  # 实时性优化：减少fallback间隔到0.5秒

            # 持续监控并推送更新的K线数据（优先使用 Redis Pub/Sub，若无消息则短周期 HTTP 轮询作为兜底）
            while True:
                if await request.is_disconnected():
                    break

                pushed = False

                # 优先从 Redis 通道读取（实时性优化：减少超时时间）
                if pubsub:
                    try:
                        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1)  # 从0.5秒降到0.1秒
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = raw

                            # 兼容直接 bars 数组或完整 content 对象
                            if isinstance(payload, dict) and "bars" in payload:
                                content = payload
                            elif isinstance(payload, list):
                                content = {
                                    "symbol": symbol,
                                    "market": market,
                                    "category": category,
                                    "count": len(payload),
                                    "bars": payload,
                                }
                            else:
                                content = {
                                    "symbol": symbol,
                                    "market": market,
                                    "category": category,
                                    "count": 0,
                                    "bars": [],
                                }

                            data = json.dumps(content, ensure_ascii=False)
                            yield f"data: {data}\n\n"
                            last_push = datetime.utcnow()
                            pushed = True
                    except Exception as e:
                        logger.error(f"[CB-SSE] Redis pubsub error for bars, fallback to HTTP: {e}")
                        pubsub = None

                # 如果近期没有推送，则用 HTTP 兜底抓取一次
                if not pushed and datetime.utcnow() - last_push > fallback_interval:
                    try:
                        bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
                        bar_items = []
                        for bar in bars:
                            bar_items.append(
                                {
                                    "symbol": getattr(bar, "symbol", symbol),
                                    "market": market,
                                    "category": category,
                                    "time": getattr(bar, "time", datetime.utcnow()).isoformat()
                                    if isinstance(getattr(bar, "time", None), datetime)
                                    else str(getattr(bar, "time", datetime.utcnow())),
                                    "open": float(getattr(bar, "open_price", 0.0)),
                                    "high": float(getattr(bar, "high_price", 0.0)),
                                    "low": float(getattr(bar, "low_price", 0.0)),
                                    "close": float(getattr(bar, "close_price", 0.0)),
                                    "volume": int(getattr(bar, "volume", 0)),
                                    "amount": float(getattr(bar, "amount", 0.0)),
                                }
                            )

                        content = {
                            "symbol": symbol,
                            "market": market,
                            "category": category,
                            "count": len(bar_items),
                            "bars": bar_items,
                        }

                        if await request.is_disconnected():
                            break
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                        last_push = datetime.utcnow()
                    except Exception as e:
                        logger.error(f"[CB-SSE] Error getting realtime bars (fallback): {e}")
                        await asyncio.sleep(0.2)

                # 实时性优化：减少轮询间隔，确保及时接收数据
                await asyncio.sleep(0.01)  # 从0.05秒降到0.01秒
        except Exception as exc:
            logger.error(f"[CB-SSE] 事件生成器异常: {exc}", exc_info=True)
            err = json.dumps({"error": str(exc)}, ensure_ascii=False)
            yield f"data: {err}\n\n"
            performance_monitor.record("sse_realtime_cb_bars", time.time() - start_time, success=False)
        finally:
            # 注销订阅
            data_publisher_service = getattr(request.app.state, "data_publisher_service", None)
            if data_publisher_service:
                channel = f"bars:CB{market}{symbol}:{category}"
                await data_publisher_service.unregister_subscription(channel)
            
            # 注销SSE连接
            await sse_connection_manager.unregister_connection(connection_id)
            
            # 记录性能指标
            response_time = time.time() - start_time
            performance_monitor.record("sse_realtime_cb_bars", response_time, success=True)
            
            try:
                if pubsub:
                    await pubsub.close()
                if redis:
                    await redis.close()
            except Exception:
                pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
            "X-Accel-Buffering": "no",
        },
    )


@router.get(
    "/quote",
    summary="获取可转债实时报价",
    description="根据 `symbol` 和 `market` 获取可转债最新实时报价。",
)
async def get_quote(
    symbol: str = Query(description="可转债代码，如 `110050`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    vm: ConvertibleBondViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        cb = await vm.get_quote(symbol=symbol, market=market)
        if not cb:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"无法获取 {symbol} 的报价数据"
            )
        
        content = {
            "symbol": cb.symbol,
            "market": market,
            "name": cb.name,
            "last_price": cb.last_price,
            "open": cb.open_price,
            "high": cb.high_price,
            "low": cb.low_price,
            "pre_close": cb.pre_close_price,
            "volume": cb.volume,
            "amount": cb.amount,
            "timestamp": cb.timestamp.isoformat() if cb.timestamp else None,
            "conversion_price": cb.conversion_price,
            "premium_rate": getattr(cb, 'premium_rate', 0.0),  # 使用getattr避免AttributeError
            "ytm": getattr(cb, 'ytm', 0.0)  # 使用getattr避免AttributeError
        }        
        return JSONResponse(content=content)
    except Exception as exc:
        # 如果是数据未找到的情况，返回404；否则返回503
        if "无法获取" in str(exc):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        else:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"获取可转债报价失败: {exc}")
@router.get(
    "/list",
    summary="可转债列表",
    description="按市场返回可转债列表。",
)
async def list_convertible_bonds(
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: Optional[int] = Query(None, description="限制数量"),
    vm: ConvertibleBondViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        data = await vm.list_convertible_bonds(market=market, limit=limit)
        content = {
            "market": market, 
            "total": len(data), 
            "count": len(data), 
            "items": data,
            "message": "数据获取成功" if data else "无法从数据源获取可转债列表，请检查网络连接或稍后重试"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "market": market,
            "total": 0,
            "count": 0,
            "items": [],
            "message": f"数据源暂时不可用: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.post(
    "/admin/refresh-cache",
    summary="刷新可转债列表缓存（管理用途）",
    description="手动触发可转债列表缓存刷新，返回刷新结果和缓存数据量。仅用于排查。",
)
async def refresh_cb_cache(
    market: str = Query("ALL", description="市场：SH / SZ / ALL"),
    limit: Optional[int] = Query(None, description="限制数量，默认全量"),
    vm: ConvertibleBondViewModel = Depends(get_vm),
):
    markets = ["SH", "SZ"] if market.upper() == "ALL" else [market.upper()]
    refreshed: List[str] = []
    errors: List[str] = []

    for m in markets:
        try:
            await vm.refresh_cb_cache(market=m, limit=limit)
            refreshed.append(m)
        except Exception as exc:
            errors.append(f"{m}:{exc}")

    # 读取缓存统计
    counts: Dict[str, Any] = {}
    for m in markets:
        try:
            cache_key = f"cb:list:{m}:{limit or 'all'}"
            cached = await vm.cache.get(cache_key)
            counts[m] = len(cached) if cached else 0
        except Exception as exc:
            counts[m] = f"cache_error:{exc}"

    content = {
        "markets": markets,
        "refreshed": refreshed,
        "errors": errors,
        "cache_counts": counts,
        "message": "刷新完成" if not errors else "刷新部分失败",
    }
    status_code = 200 if not errors else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(content=content, status_code=status_code)


@router.get(
    "/list-paged",
    summary="分页获取可转债列表",
    description="按市场分页返回可转债列表。",
)
async def list_convertible_bonds_paged(
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    page: int = Query(1, ge=1, description="页码，从1开始"),
    size: int = Query(20, ge=1, le=100, description="每页数量"),
    vm: ConvertibleBondViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        result = await vm.list_convertible_bonds_paged(market=market, page=page, size=size)
        content = {
            "market": market,
            "data": result.get("data", []),
            "total": result.get("total", 0),
            "page": result.get("page", page),
            "size": result.get("size", size),
            "pages": result.get("pages", 0),
            "message": "数据获取成功"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "market": market,
            "data": [],
            "total": 0,
            "page": page,
            "size": size,
            "pages": 0,
            "message": f"数据源暂时不可用: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/sse/quotes",
    summary="SSE批量可转债实时报价",
    description="通过SSE实时推送多个可转债的批量报价，建立连接后先推送一次当前报价，之后按固定频率推送最新报价。",
)
async def sse_cb_quotes(
    request: Request,
    symbols: str = Query(..., description="逗号分隔的可转债代码列表，如 `123239,113689`"),
):
    """
    SSE批量可转债实时报价接口：
    - 支持多个可转债代码，自动根据代码前缀推断市场（SH/SZ）
    - 建立连接后立即推送一次当前报价
    - 之后每秒推送一次最新报价（小规模标的场景）
    """
    from fastapi.responses import StreamingResponse
    import asyncio
    import json
    import logging
    from datetime import datetime, timedelta

    logger = logging.getLogger(__name__)
    provider = request.app.state.provider
    settings = getattr(request.app.state, "settings", None)
    redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")

    # 解析 symbols 参数，推断市场
    pairs: List[Tuple[str, str]] = []
    for token in [x.strip() for x in symbols.split(",") if x.strip()]:
        upper = token.upper()
        mkt: str = ""
        sym: str = ""
        # 可转债代码一般为6位数字
        if len(upper) == 6 and upper.isdigit():
            prefix = upper[:3]
            # 上海可转债：110/113/118开头
            if prefix in ("110", "113", "118"):
                mkt = "SH"
                sym = upper
            # 深圳可转债：123/127/128开头
            elif prefix in ("123", "127", "128"):
                mkt = "SZ"
                sym = upper
        if mkt and sym:
            pairs.append((mkt, sym))

    if not pairs:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="symbols 参数格式不正确或无法识别市场",
        )

    # SSE连接管理
    client_ip = request.client.host if request.client else "unknown"
    connection_id = f"{client_ip}_quotes_{hash(symbols)}"
    
    # 注册SSE连接
    if not await sse_connection_manager.register_connection(connection_id, client_ip):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SSE连接数已达上限，请稍后再试"
        )
    
    async def event_generator():
        redis = None
        pubsub = None
        start_time = time.time()
        try:
            logger.info(f"[CB-SSE] 开始批量可转债报价推送，pairs: {pairs}, connection_id={connection_id}")

            # 立即发送一次当前报价
            try:
                quotes = await provider.get_cb_quotes_batch(pairs)
            except Exception as exc:
                logger.error(f"[CB-SSE] 获取初始可转债报价失败: {exc}", exc_info=True)
                err = json.dumps({"error": str(exc)}, ensure_ascii=False)
                yield f"data: {err}\n\n"
                return

            content = {"count": len(quotes), "items": quotes}
            data = json.dumps(content, ensure_ascii=False)
            yield f"data: {data}\n\n"

            # 准备 Redis 订阅（每个标的对应一个 channel，例如 cb:quotes:SZ123039）
            channels = [f"cb:quotes:{mkt}{sym}" for mkt, sym in pairs]
            
            # 注册订阅到数据发布服务
            data_publisher_service = getattr(request.app.state, "data_publisher_service", None)
            if data_publisher_service:
                for mkt, sym in pairs:
                    channel = f"cb:quotes:{mkt}{sym}"
                    await data_publisher_service.register_subscription(
                        channel=channel,
                        market=mkt,
                        symbol=sym,
                        category=None,  # 报价没有category
                    )
            
            try:
                redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
                pubsub = redis.pubsub()
                if channels:
                    await pubsub.subscribe(*channels)
            except Exception as e:
                logger.error(f"[CB-SSE] Redis subscribe failed, fallback to HTTP polling: {e}")
                redis = None
                pubsub = None

            last_push = datetime.utcnow()
            fallback_interval = timedelta(seconds=0.5)  # 实时性优化：减少fallback间隔到0.5秒

            # 定时推送最新报价（优先使用 Redis Pub/Sub，若无消息则短周期 HTTP 轮询作为兜底）
            while True:
                if await request.is_disconnected():
                    break

                message_pushed = False

                # Redis 通道消息（实时性优化：减少超时时间）
                if pubsub:
                    try:
                        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1)  # 从0.5秒降到0.1秒
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = {"items": raw}

                            # 兼容批量和单条
                            if isinstance(payload, dict) and "items" in payload:
                                content = payload
                            else:
                                content = {"count": 1, "items": [payload]}

                            data = json.dumps(content, ensure_ascii=False)
                            yield f"data: {data}\n\n"
                            last_push = datetime.utcnow()
                            message_pushed = True
                    except Exception as e:
                        logger.error(f"[CB-SSE] Redis pubsub error, fallback to HTTP: {e}")
                        pubsub = None

                # HTTP 兜底：若近期无推送，则主动抓取一次
                if not message_pushed and datetime.utcnow() - last_push > fallback_interval:
                    try:
                        quotes = await provider.get_cb_quotes_batch(pairs)
                        if await request.is_disconnected():
                            break
                        content = {"count": len(quotes), "items": quotes}
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                        last_push = datetime.utcnow()
                    except Exception as exc:
                        logger.error(f"[CB-SSE] 获取可转债报价数据失败 (fallback): {exc}", exc_info=True)
                        await asyncio.sleep(0.2)

                # 实时性优化：减少轮询间隔，确保及时接收数据
                await asyncio.sleep(0.01)  # 从0.05秒降到0.01秒
        except Exception as exc:
            logger.error(f"[CB-SSE] 事件生成器异常: {exc}", exc_info=True)
            err = json.dumps({"error": str(exc)}, ensure_ascii=False)
            yield f"data: {err}\n\n"
            performance_monitor.record("sse_cb_quotes", time.time() - start_time, success=False)
        finally:
            # 注销订阅
            data_publisher_service = getattr(request.app.state, "data_publisher_service", None)
            if data_publisher_service:
                for mkt, sym in pairs:
                    channel = f"cb:quotes:{mkt}{sym}"
                    await data_publisher_service.unregister_subscription(channel)
            
            # 注销SSE连接
            await sse_connection_manager.unregister_connection(connection_id)
            
            # 记录性能指标
            response_time = time.time() - start_time
            performance_monitor.record("sse_cb_quotes", response_time, success=True)
            
            try:
                if pubsub:
                    await pubsub.close()
                if redis:
                    await redis.close()
            except Exception:
                pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
            "X-Accel-Buffering": "no",
        },
    )
