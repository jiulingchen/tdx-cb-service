"""
WebSocket 路由 - 使用私有二进制协议实现双向实时通信

特性：
- 二进制协议，减少传输开销
- 增量更新，只传输变化的数据
- 数据压缩（zstd/gzip），进一步减少传输量
- 双向通信，支持客户端订阅/取消订阅
"""
import asyncio
import json
import logging
import time
from typing import List, Tuple, Optional
from datetime import datetime, timedelta

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Query

from app.core.websocket_manager import websocket_manager
from app.core.websocket_protocol import WebSocketProtocol, MessageType, MessageFlags
from app.core.performance_monitor import performance_monitor
from app.domains.cb.viewmodels.cb_viewmodel import ConvertibleBondViewModel
from app.domain.models import MarketLiteral

logger = logging.getLogger(__name__)

router = APIRouter(tags=["cb-websocket"])


def get_vm(websocket) -> ConvertibleBondViewModel:
    """获取ConvertibleBondViewModel实例"""
    if hasattr(websocket.app.state, "cb_viewmodel"):
        return websocket.app.state.cb_viewmodel
    raise ValueError("服务未初始化")


@router.websocket("/ws/quotes")
async def websocket_quotes(
    websocket: WebSocket,
    symbols: str = Query(..., description="可转债代码，逗号分隔，如 123239,110050"),
):
    """
    WebSocket 实时报价推送（二进制协议）
    
    协议特性：
    - 使用私有二进制协议
    - 支持增量更新
    - 支持数据压缩（zstd/gzip）
    - 双向通信，支持订阅/取消订阅
    """
    client_ip = websocket.client.host if websocket.client else "unknown"
    connection_id = None
    protocol = WebSocketProtocol(enable_compression=True, enable_incremental=True)
    start_time = time.time()
    
    try:
        # 接受WebSocket连接
        await websocket.accept()
        
        # 注册连接
        connection_id = await websocket_manager.register_connection(websocket, client_ip)
        if not connection_id:
            await websocket.close(code=1008, reason="连接数已达上限")
            return
        
        logger.info(
            f"[CB-WS] WebSocket连接建立: connection_id={connection_id}, "
            f"ip={client_ip}, symbols={symbols}"
        )
        
        # 解析 symbols 参数
        pairs: List[Tuple[str, str]] = []
        for token in [x.strip() for x in symbols.split(",") if x.strip()]:
            upper = token.upper()
            if len(upper) == 6 and upper.isdigit():
                prefix = upper[:3]
                if prefix in ("110", "113", "118"):
                    pairs.append(("SH", upper))
                elif prefix in ("123", "127", "128"):
                    pairs.append(("SZ", upper))
        
        if not pairs:
            error_msg = protocol.encode(
                MessageType.ERROR,
                {"error": "symbols 参数格式不正确或无法识别市场"}
            )
            await websocket.send_bytes(error_msg)
            await websocket.close(code=1008, reason="参数错误")
            return
        
        # 获取viewmodel
        vm = get_vm(websocket)
        
        # 订阅所有通道
        channels = []
        for mkt, sym in pairs:
            channel = f"cb:quotes:{mkt}{sym}"
            channels.append(channel)
            await websocket_manager.subscribe(connection_id, channel)
            
            # 注册到数据发布服务
            data_publisher_service = getattr(websocket.app.state, "data_publisher_service", None)
            if data_publisher_service:
                await data_publisher_service.register_subscription(
                    channel=channel,
                    market=mkt,
                    symbol=sym,
                    category=None,
                )
        
        # 发送初始数据（全量）
        try:
            # 批量获取报价
            provider = getattr(websocket.app.state, "provider", None)
            if provider:
                quotes_data = await provider.get_cb_quotes_batch(pairs)
                quotes_list = [
                    {
                        "symbol": q.get("symbol") or q.get("code", ""),
                        "name": q.get("name", ""),
                        "market": q.get("market", ""),
                        "price": float(q.get("price") or q.get("last_price", 0.0)),
                        "change": float(q.get("change") or q.get("change_pct", 0.0)),
                        "volume": int(q.get("volume", 0)),
                        "amount": float(q.get("amount", 0.0)),
                    }
                    for q in quotes_data
                ]
            else:
                quotes_list = []
            
            initial_data = {
                "count": len(quotes_list),
                "items": quotes_list,
            }
            
            # 编码并发送初始数据（全量）
            cache_key = f"quotes:{connection_id}"
            initial_msg = protocol.encode(
                MessageType.QUOTE,
                initial_data,
                cache_key=cache_key,
                force_full=True,  # 初始数据强制全量
            )
            await websocket.send_bytes(initial_msg)
            
        except Exception as e:
            logger.error(f"[CB-WS] 获取初始报价失败: {e}", exc_info=True)
            error_msg = protocol.encode(
                MessageType.ERROR,
                {"error": f"获取初始报价失败: {str(e)}"}
            )
            await websocket.send_bytes(error_msg)
        
        # 启动接收消息任务（处理客户端订阅/取消订阅）
        async def receive_messages():
            """接收客户端消息"""
            try:
                while True:
                    try:
                        # 接收二进制消息
                        data = await asyncio.wait_for(websocket.receive_bytes(), timeout=30.0)
                        
                        # 解码消息
                        try:
                            msg_type, msg_data, is_compressed, is_incremental = protocol.decode(data)
                            
                            if msg_type == MessageType.SUBSCRIBE:
                                # 处理订阅请求
                                symbol = msg_data.get("symbol")
                                market = msg_data.get("market")
                                if symbol and market:
                                    channel = f"cb:quotes:{market}{symbol}"
                                    await websocket_manager.subscribe(connection_id, channel)
                                    
                                    # 注册到数据发布服务
                                    data_publisher_service = getattr(websocket.app.state, "data_publisher_service", None)
                                    if data_publisher_service:
                                        await data_publisher_service.register_subscription(
                                            channel=channel,
                                            market=market,
                                            symbol=symbol,
                                            category=None,
                                        )
                                    
                                    logger.info(f"[CB-WS] 订阅: connection_id={connection_id}, channel={channel}")
                            
                            elif msg_type == MessageType.UNSUBSCRIBE:
                                # 处理取消订阅请求
                                symbol = msg_data.get("symbol")
                                market = msg_data.get("market")
                                if symbol and market:
                                    channel = f"cb:quotes:{market}{symbol}"
                                    await websocket_manager.unsubscribe(connection_id, channel)
                                    
                                    # 注销订阅
                                    data_publisher_service = getattr(websocket.app.state, "data_publisher_service", None)
                                    if data_publisher_service:
                                        await data_publisher_service.unregister_subscription(channel)
                                    
                                    protocol.clear_cache(f"quotes:{connection_id}:{channel}")
                                    logger.info(f"[CB-WS] 取消订阅: connection_id={connection_id}, channel={channel}")
                            
                            elif msg_type == MessageType.HEARTBEAT:
                                # 心跳响应
                                heartbeat_response = protocol.encode(MessageType.HEARTBEAT, {"timestamp": time.time()})
                                await websocket.send_bytes(heartbeat_response)
                            
                        except Exception as e:
                            logger.error(f"[CB-WS] 解码消息失败: {e}", exc_info=True)
                            error_msg = protocol.encode(
                                MessageType.ERROR,
                                {"error": f"消息解码失败: {str(e)}"}
                            )
                            await websocket.send_bytes(error_msg)
                    
                    except asyncio.TimeoutError:
                        # 发送心跳
                        heartbeat = protocol.encode(MessageType.HEARTBEAT, {"timestamp": time.time()})
                        await websocket.send_bytes(heartbeat)
                    
                    except WebSocketDisconnect:
                        break
                    except Exception as e:
                        logger.error(f"[CB-WS] 接收消息异常: {e}", exc_info=True)
                        break
            
            except WebSocketDisconnect:
                logger.info(f"[CB-WS] 客户端断开连接: connection_id={connection_id}")
            except Exception as e:
                logger.error(f"[CB-WS] 接收消息任务异常: {e}", exc_info=True)
        
        # 启动接收任务
        receive_task = asyncio.create_task(receive_messages())
        
        # 订阅Redis Pub/Sub并转发消息
        import redis.asyncio as aioredis
        settings = getattr(websocket.app.state, "settings", None)
        redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")
        
        redis = None
        pubsub = None
        
        try:
            redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
            pubsub = redis.pubsub()
            if channels:
                await pubsub.subscribe(*channels)
        except Exception as e:
            logger.error(f"[CB-WS] Redis订阅失败: {e}")
            redis = None
            pubsub = None
        
        last_push = datetime.utcnow()
        fallback_interval = timedelta(seconds=0.5)
        
        # 主循环：从Redis接收消息并转发
        try:
            while True:
                # 检查连接状态
                if receive_task.done():
                    break
                
                pushed = False
                
                # 从Redis Pub/Sub接收消息
                if pubsub:
                    try:
                        message = await asyncio.wait_for(
                            pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1),
                            timeout=0.1
                        )
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = raw
                            
                            # 构建消息数据
                            if isinstance(payload, dict) and "items" in payload:
                                content = payload
                            else:
                                content = {"count": 1, "items": [payload]}
                            
                            # 编码并发送（增量更新）
                            cache_key = f"quotes:{connection_id}"
                            msg = protocol.encode(
                                MessageType.QUOTE,
                                content,
                                cache_key=cache_key,
                                force_full=False,  # 使用增量更新
                            )
                            
                            # 只有数据非空时才发送（增量更新可能为空）
                            if len(msg) > protocol.MIN_PACKET_SIZE:
                                await websocket.send_bytes(msg)
                                last_push = datetime.utcnow()
                                pushed = True
                    
                    except asyncio.TimeoutError:
                        pass
                    except Exception as e:
                        logger.error(f"[CB-WS] Redis消息处理失败: {e}", exc_info=True)
                
                # HTTP兜底
                if not pushed and datetime.utcnow() - last_push > fallback_interval:
                    try:
                        provider = getattr(websocket.app.state, "provider", None)
                        if provider:
                            quotes_data = await provider.get_cb_quotes_batch(pairs)
                            content = {
                                "count": len(quotes_data),
                                "items": quotes_data,
                            }
                            
                            cache_key = f"quotes:{connection_id}"
                            msg = protocol.encode(
                                MessageType.QUOTE,
                                content,
                                cache_key=cache_key,
                                force_full=False,
                            )
                            
                            if len(msg) > protocol.MIN_PACKET_SIZE:
                                await websocket.send_bytes(msg)
                                last_push = datetime.utcnow()
                    
                    except Exception as e:
                        logger.error(f"[CB-WS] HTTP兜底失败: {e}", exc_info=True)
                
                await asyncio.sleep(0.01)
        
        except WebSocketDisconnect:
            logger.info(f"[CB-WS] WebSocket断开: connection_id={connection_id}")
        except Exception as e:
            logger.error(f"[CB-WS] 主循环异常: {e}", exc_info=True)
        finally:
            # 取消接收任务
            if not receive_task.done():
                receive_task.cancel()
                try:
                    await receive_task
                except asyncio.CancelledError:
                    pass
            
            # 清理资源
            if connection_id:
                # 取消所有订阅
                for channel in channels:
                    await websocket_manager.unsubscribe(connection_id, channel)
                    
                    # 注销数据发布服务订阅
                    data_publisher_service = getattr(websocket.app.state, "data_publisher_service", None)
                    if data_publisher_service:
                        await data_publisher_service.unregister_subscription(channel)
                
                # 清除协议缓存
                protocol.clear_cache()
                
                # 注销连接
                await websocket_manager.unregister_connection(connection_id)
            
            # 关闭Redis连接
            if pubsub:
                try:
                    await pubsub.close()
                except Exception:
                    pass
            if redis:
                try:
                    await redis.close()
                except Exception:
                    pass
            
            # 记录性能指标
            response_time = time.time() - start_time
            performance_monitor.record("websocket_quotes", response_time, success=True)
            
            logger.info(f"[CB-WS] 连接关闭: connection_id={connection_id}, duration={response_time:.2f}s")
    
    except WebSocketDisconnect:
        logger.info(f"[CB-WS] WebSocket连接断开: connection_id={connection_id}")
    except Exception as e:
        logger.error(f"[CB-WS] WebSocket连接异常: {e}", exc_info=True)
        if connection_id:
            await websocket_manager.unregister_connection(connection_id)


@router.websocket("/ws/bars")
async def websocket_bars(
    websocket: WebSocket,
    symbol: str = Query(..., description="可转债代码，如 123239"),
    market: MarketLiteral = Query(..., description="市场：SH / SZ"),
    category: str = Query("day", description="K线周期：day/week/month/60m"),
    limit: int = Query(100, ge=1, le=500, description="返回的K线条数"),
):
    """
    WebSocket K线数据推送（二进制协议）
    
    协议特性：
    - 使用私有二进制协议
    - 支持增量更新（只发送新增的K线）
    - 支持数据压缩（zstd/gzip）
    """
    client_ip = websocket.client.host if websocket.client else "unknown"
    connection_id = None
    protocol = WebSocketProtocol(enable_compression=True, enable_incremental=True)
    start_time = time.time()
    
    try:
        # 接受WebSocket连接
        await websocket.accept()
        
        # 注册连接
        connection_id = await websocket_manager.register_connection(websocket, client_ip)
        if not connection_id:
            await websocket.close(code=1008, reason="连接数已达上限")
            return
        
        logger.info(
            f"[CB-WS] WebSocket K线连接建立: connection_id={connection_id}, "
            f"ip={client_ip}, symbol={symbol}, market={market}, category={category}"
        )
        
        # 获取viewmodel
        vm = get_vm(websocket)
        
        # 订阅K线通道
        channel = f"bars:CB{market}{symbol}:{category}"
        await websocket_manager.subscribe(connection_id, channel)
        
        # 注册到数据发布服务
        data_publisher_service = getattr(websocket.app.state, "data_publisher_service", None)
        if data_publisher_service:
            await data_publisher_service.register_subscription(
                channel=channel,
                market=market,
                symbol=symbol,
                category=category,
            )
        
        # 发送初始K线数据（全量）
        try:
            bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
            bars_list = []
            for bar in bars:
                bars_list.append({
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
                })
            
            initial_data = {
                "symbol": symbol,
                "market": market,
                "category": category,
                "count": len(bars_list),
                "bars": bars_list,
            }
            
            # 编码并发送初始数据（全量）
            cache_key = f"bars:{connection_id}:{channel}"
            initial_msg = protocol.encode(
                MessageType.BARS,
                initial_data,
                cache_key=cache_key,
                force_full=True,
            )
            await websocket.send_bytes(initial_msg)
        
        except Exception as e:
            logger.error(f"[CB-WS] 获取初始K线失败: {e}", exc_info=True)
            error_msg = protocol.encode(
                MessageType.ERROR,
                {"error": f"获取初始K线失败: {str(e)}"}
            )
            await websocket.send_bytes(error_msg)
        
        # 订阅Redis Pub/Sub
        import redis.asyncio as aioredis
        settings = getattr(websocket.app.state, "settings", None)
        redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")
        
        redis = None
        pubsub = None
        
        try:
            redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
            pubsub = redis.pubsub()
            await pubsub.subscribe(channel)
        except Exception as e:
            logger.error(f"[CB-WS] Redis订阅失败: {e}")
            redis = None
            pubsub = None
        
        last_push = datetime.utcnow()
        fallback_interval = timedelta(seconds=0.5)
        
        # 主循环：从Redis接收消息并转发
        try:
            while True:
                pushed = False
                
                # 从Redis Pub/Sub接收消息
                if pubsub:
                    try:
                        message = await asyncio.wait_for(
                            pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1),
                            timeout=0.1
                        )
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = raw
                            
                            # 构建消息数据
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
                            
                            # 编码并发送（增量更新）
                            cache_key = f"bars:{connection_id}:{channel}"
                            msg = protocol.encode(
                                MessageType.BARS,
                                content,
                                cache_key=cache_key,
                                force_full=False,
                            )
                            
                            if len(msg) > protocol.MIN_PACKET_SIZE:
                                await websocket.send_bytes(msg)
                                last_push = datetime.utcnow()
                                pushed = True
                    
                    except asyncio.TimeoutError:
                        pass
                    except Exception as e:
                        logger.error(f"[CB-WS] Redis消息处理失败: {e}", exc_info=True)
                
                # HTTP兜底
                if not pushed and datetime.utcnow() - last_push > fallback_interval:
                    try:
                        bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
                        bars_list = []
                        for bar in bars:
                            bars_list.append({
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
                            })
                        
                        content = {
                            "symbol": symbol,
                            "market": market,
                            "category": category,
                            "count": len(bars_list),
                            "bars": bars_list,
                        }
                        
                        cache_key = f"bars:{connection_id}:{channel}"
                        msg = protocol.encode(
                            MessageType.BARS,
                            content,
                            cache_key=cache_key,
                            force_full=False,
                        )
                        
                        if len(msg) > protocol.MIN_PACKET_SIZE:
                            await websocket.send_bytes(msg)
                            last_push = datetime.utcnow()
                    
                    except Exception as e:
                        logger.error(f"[CB-WS] HTTP兜底失败: {e}", exc_info=True)
                
                await asyncio.sleep(0.01)
        
        except WebSocketDisconnect:
            logger.info(f"[CB-WS] WebSocket断开: connection_id={connection_id}")
        except Exception as e:
            logger.error(f"[CB-WS] 主循环异常: {e}", exc_info=True)
        finally:
            # 清理资源
            if connection_id:
                # 取消订阅
                await websocket_manager.unsubscribe(connection_id, channel)
                
                # 注销数据发布服务订阅
                data_publisher_service = getattr(websocket.app.state, "data_publisher_service", None)
                if data_publisher_service:
                    await data_publisher_service.unregister_subscription(channel)
                
                # 清除协议缓存
                protocol.clear_cache(f"bars:{connection_id}:{channel}")
                
                # 注销连接
                await websocket_manager.unregister_connection(connection_id)
            
            # 关闭Redis连接
            if pubsub:
                try:
                    await pubsub.close()
                except Exception:
                    pass
            if redis:
                try:
                    await redis.close()
                except Exception:
                    pass
            
            # 记录性能指标
            response_time = time.time() - start_time
            performance_monitor.record("websocket_bars", response_time, success=True)
            
            logger.info(f"[CB-WS] K线连接关闭: connection_id={connection_id}, duration={response_time:.2f}s")
    
    except WebSocketDisconnect:
        logger.info(f"[CB-WS] WebSocket K线连接断开: connection_id={connection_id}")
    except Exception as e:
        logger.error(f"[CB-WS] WebSocket K线连接异常: {e}", exc_info=True)
        if connection_id:
            await websocket_manager.unregister_connection(connection_id)
