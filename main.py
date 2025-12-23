"""
可转债服务 - 独立启动模块
"""
import sys
import os
from pathlib import Path

# 添加 common-infra 到 Python 路径（必须在所有导入之前）
common_infra_path = Path(__file__).parent.parent / "tdx-common-infra"
common_infra_str = str(common_infra_path.absolute())

# 确保路径存在
if not common_infra_path.exists():
    raise ImportError(f"找不到共享基础设施模块: {common_infra_str}")

# 先添加 common-infra 到 Python 路径
if common_infra_str not in sys.path:
    sys.path.insert(0, common_infra_str)

# 再将当前服务模块的路径添加到 sys.path（必须在 common-infra 之后插入，这样会在最前面，优先找到 app.domains）
current_service_path = str(Path(__file__).parent.absolute())
if current_service_path not in sys.path:
    sys.path.insert(0, current_service_path)

# 也设置环境变量，确保子进程也能访问（服务模块在前）
combined_path = os.pathsep.join([current_service_path, common_infra_str])
os.environ["PYTHONPATH"] = combined_path + os.pathsep + os.environ.get("PYTHONPATH", "")

import asyncio
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import ORJSONResponse

# 从 common-infra 导入
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.service_locator import ServiceLocator

# 导入中间件
# 从当前服务导入（middleware 在当前服务中，不冲突 app.core）
from app.middleware import (
    RateLimitMiddleware,
    TimeoutMiddleware,
    RequestLoggingMiddleware,
    ConcurrencyControlMiddleware,
)
from app.middleware.sse_connection_manager import sse_connection_manager

# 导入性能监控
from app.core.performance_monitor import performance_monitor

# 导入Pub/Sub发布服务
from app.core.pubsub_publisher import PubSubPublisher
from app.core.data_publisher_service import DataPublisherService

# 导入可转债领域组件
from app.domains.cb.routes.cb_router import router as cb_router
from app.domains.cb.routes.websocket_router import router as websocket_router
from app.domains.cb.repositories.impl.tdx_cb_repository import TdxConvertibleBondRepository
from app.domains.cb.services.cb_service import ConvertibleBondService
from app.domains.cb.viewmodels.cb_viewmodel import ConvertibleBondViewModel


def create_app() -> FastAPI:
    """创建 FastAPI 应用"""
    settings = get_settings()
    configure_logging(settings.LOG_LEVEL)

    api_description = (
        "# TDX 可转债服务 API\n\n"
        "提供可转债市场数据服务，包括实时行情、K线数据、基本信息等。\n\n"
    )

    # 创建缓存和提供者（优化连接池配置）
    cache = ServiceLocator.create_cache(
        cache_type=settings.CACHE_BACKEND.lower(),
        redis_url=settings.REDIS_URL,
        key_prefix=settings.REDIS_PREFIX,
        default_ttl_seconds=settings.DEFAULT_CACHE_TTL_SECONDS,
        # Redis 连接池优化配置（增加到100以提高并发性能）
        max_connections=getattr(settings, "REDIS_MAX_CONNECTIONS", 100),
        socket_connect_timeout=getattr(settings, "REDIS_SOCKET_CONNECT_TIMEOUT", 5.0),
        socket_timeout=getattr(settings, "REDIS_SOCKET_TIMEOUT", 5.0),
        retry_on_timeout=getattr(settings, "REDIS_RETRY_ON_TIMEOUT", True),
        health_check_interval=15,
    )

    provider = ServiceLocator.create_market_provider(
        provider_type="pytdx",
        max_workers=settings.PYTDX_MAX_WORKERS,
        timeout_seconds=int(settings.PYTDX_TIMEOUT_SECONDS),
    )
    akshare_provider = ServiceLocator.create_alt_provider(provider_type="akshare")

    app = FastAPI(
        default_response_class=ORJSONResponse,
        title="TDX 可转债服务",
        description=api_description,
        version="0.1.0",
        docs_url="/docs",
        redoc_url="/redoc",
    )

    # 附加依赖到 app state
    app.state.settings = settings
    app.state.cache = cache
    app.state.provider = provider
    app.state.akshare_provider = akshare_provider

    # 创建Pub/Sub发布器
    pubsub_publisher = PubSubPublisher(
        redis_url=settings.REDIS_URL,
        max_connections=20,  # 发布服务专用连接池
        reconnect_interval=5.0,
    )
    
    # 预创建可转债仓储、服务和视图模型单例
    cb_repository = TdxConvertibleBondRepository(provider)
    cb_service = ConvertibleBondService(cb_repository)
    cb_viewmodel = ConvertibleBondViewModel(cache=cache, service=cb_service, akshare_provider=akshare_provider)
    
    # 创建数据发布服务（传入cb_service用于获取K线数据）
    # 实时性优化：减少发布间隔，确保数据及时推送
    data_publisher_service = DataPublisherService(
        publisher=pubsub_publisher,
        provider=provider,
        cb_service=cb_service,  # 用于获取K线数据
        base_interval_seconds=0.3,  # 基础发布间隔0.3秒（实时性优化）
        min_interval_seconds=0.1,   # 最小间隔0.1秒（高并发时保持高频发布）
        max_interval_seconds=2.0,  # 最大间隔2秒（无订阅者时）
    )

    app.state.cb_repository = cb_repository
    app.state.cb_service = cb_service
    app.state.cb_viewmodel = cb_viewmodel
    app.state.pubsub_publisher = pubsub_publisher
    app.state.data_publisher_service = data_publisher_service
    
    # WebSocket管理器
    from app.core.websocket_manager import websocket_manager
    app.state.websocket_manager = websocket_manager

    # 添加高性能中间件（按顺序执行，从外到内）
    # 1. 请求日志中间件（最外层，最先执行）
    app.add_middleware(
        RequestLoggingMiddleware,
        log_slow_requests=True,
        slow_threshold=1.0,  # 超过1秒的请求记录为慢请求
    )
    
    # 2. 超时中间件
    app.add_middleware(
        TimeoutMiddleware,
        timeout_seconds=float(getattr(settings, "TIMEOUT", 60)),  # 使用配置的超时时间
    )
    
    # 3. 并发控制中间件
    max_concurrent = getattr(settings, "MAX_CONCURRENT_REQUESTS", 0)
    if max_concurrent > 0:
        app.add_middleware(
            ConcurrencyControlMiddleware,
            max_concurrent=max_concurrent,
        )
    
    # 4. 限流中间件
    app.add_middleware(
        RateLimitMiddleware,
        requests_per_minute=int(getattr(settings, "RATE_LIMIT_REQUESTS_PER_MINUTE", 100)),
        requests_per_second=int(getattr(settings, "RATE_LIMIT_REQUESTS_PER_SECOND", 10)),
    )
    
    # 5. CORS 中间件（最内层，最后执行）
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://127.0.0.1:5173",
            "http://localhost:5173",
            "http://127.0.0.1:3000",
            "http://localhost:3000",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # 注册路由
    app.include_router(cb_router, prefix="/api/cb", tags=["cb"])
    app.include_router(websocket_router, prefix="/api/cb", tags=["cb-websocket"])

    # 启动预热 + 后台缓存刷新
    @app.on_event("startup")
    async def startup_warmup():
        """应用启动时预热，提高首次请求速度"""
        import logging
        logger = logging.getLogger(__name__)

        try:
            logger.info("[cb] 开始应用预热...")

            # 预热缓存连接（如果是 Redis）
            if hasattr(cache, "redis"):
                try:
                    await cache.get("__cb_warmup__")
                    logger.info("[cb] ✅ 缓存连接预热成功")
                except Exception as e:
                    logger.warning(f"[cb] 缓存预热失败: {e}")

            # 预热数据提供者连接
            connect_func = getattr(provider, "_connect", None)
            if callable(connect_func):
                try:
                    connect_func()
                    logger.info("[cb] ✅ 数据提供者连接预热成功")
                except Exception as e:
                    logger.warning(f"[cb] 数据提供者预热失败: {e}")

            # 启动阶段：同步刷新一次可转债列表缓存
            try:
                logger.info("[cb] 开始同步刷新可转债列表缓存（启动阶段）...")
                await cb_viewmodel.refresh_cb_cache(market="SH", limit=None)
                await cb_viewmodel.refresh_cb_cache(market="SZ", limit=None)
                logger.info("[cb] 启动阶段可转债列表缓存刷新完成")
            except Exception as e:
                logger.warning(f"[cb] 启动阶段可转债列表缓存刷新失败: {e}")

            logger.info("[cb] 应用预热完成")

            # 启动后台任务：周期性刷新可转债列表缓存（使用简单的asyncio任务）
            async def _sync_cb_lists_loop():
                """周期性刷新可转债列表缓存的后台任务"""
                import asyncio
                while True:
                    try:
                        await asyncio.sleep(300)  # 每5分钟
                        markets = ["SH", "SZ"]
                        for m in markets:
                            try:
                                await cb_viewmodel.refresh_cb_cache(market=m, limit=None)
                            except Exception as e:
                                logger.warning(f"[cb] 刷新可转债列表缓存失败: market={m}, error={e}")
                    except asyncio.CancelledError:
                        logger.info("[cb] 可转债列表缓存同步任务已取消")
                        break
                    except Exception as e:
                        logger.error(f"[cb] 可转债列表缓存同步任务出错: {e}", exc_info=True)
                        await asyncio.sleep(60)  # 出错后等待1分钟再重试

            # 启动后台任务
            sync_task = asyncio.create_task(_sync_cb_lists_loop())
            app.state.sync_cb_lists_task = sync_task
            logger.info("[cb] 已启动可转债列表缓存同步后台任务")

            # 启动数据发布服务（Pub/Sub）
            try:
                await data_publisher_service.start()
                logger.info("[cb] ✅ 数据发布服务已启动（Redis Pub/Sub）")
            except Exception as e:
                logger.warning(f"[cb] 数据发布服务启动失败: {e}")

        except Exception as e:
            logger.error(f"[cb] 应用预热过程中出错: {e}", exc_info=True)
            # 不要让预热失败阻止应用启动
    
    @app.on_event("shutdown")
    async def shutdown_cleanup():
        """应用关闭时清理资源"""
        import logging
        logger = logging.getLogger(__name__)
        try:
            logger.info("[cb] 开始应用关闭清理...")
            
            # 停止数据发布服务
            try:
                await data_publisher_service.stop()
                logger.info("[cb] 数据发布服务已停止")
            except Exception as e:
                logger.warning(f"[cb] 停止数据发布服务时出错: {e}")
            
            # 停止后台任务
            if hasattr(app.state, "sync_cb_lists_task"):
                sync_task = app.state.sync_cb_lists_task
                sync_task.cancel()
                try:
                    await sync_task
                except asyncio.CancelledError:
                    pass
            
            logger.info("[cb] 应用关闭清理完成")
        except Exception as e:
            logger.error(f"[cb] 应用关闭清理过程中出错: {e}", exc_info=True)

    # 健康检查（增强版）
    @app.get("/health", tags=["system"])
    async def health_check():
        """增强的健康检查，检查各个组件的状态"""
        import logging
        logger = logging.getLogger(__name__)
        
        health_status = {
            "status": "healthy",
            "service": "cb-service",
            "version": "0.1.0",
            "checks": {}
        }
        
        # 检查缓存连接
        try:
            if hasattr(cache, "redis"):
                await cache.get("__health_check__")
                health_status["checks"]["cache"] = "ok"
            else:
                health_status["checks"]["cache"] = "ok (memory cache)"
        except Exception as e:
            health_status["checks"]["cache"] = f"error: {str(e)}"
            health_status["status"] = "degraded"
        
        # 检查数据提供者
        try:
            connect_func = getattr(provider, "_connect", None)
            if callable(connect_func):
                connect_func()
                health_status["checks"]["provider"] = "ok"
            else:
                health_status["checks"]["provider"] = "ok (no connect method)"
        except Exception as e:
            health_status["checks"]["provider"] = f"error: {str(e)}"
            health_status["status"] = "degraded"
        
        # 检查SSE连接状态
        try:
            sse_stats = sse_connection_manager.get_stats()
            health_status["checks"]["sse_connections"] = sse_stats
        except Exception as e:
            health_status["checks"]["sse_connections"] = f"error: {str(e)}"
        
        # 检查后台任务状态
        try:
            sync_task = getattr(app.state, "sync_cb_lists_task", None)
            if sync_task:
                health_status["checks"]["background_tasks"] = {
                    "sync_cb_lists": "running" if not sync_task.done() else "stopped"
                }
            else:
                health_status["checks"]["background_tasks"] = "not_started"
        except Exception as e:
            health_status["checks"]["background_tasks"] = f"error: {str(e)}"
        
        # 检查WebSocket连接状态
        try:
            ws_manager = getattr(app.state, "websocket_manager", None)
            if ws_manager:
                ws_stats = ws_manager.get_stats()
                health_status["checks"]["websocket"] = ws_stats
            else:
                health_status["checks"]["websocket"] = "not_initialized"
        except Exception as e:
            health_status["checks"]["websocket"] = f"error: {str(e)}"
        
        # 性能指标
        try:
            perf_stats = performance_monitor.get_global_stats()
            health_status["performance"] = perf_stats
        except Exception as e:
            logger.warning(f"[HealthCheck] 获取性能指标失败: {e}")
        
        return health_status
    
    @app.get("/websocket/stats", tags=["system"])
    async def websocket_stats():
        """WebSocket连接统计"""
        from app.core.websocket_manager import websocket_manager
        return {
            "websocket": websocket_manager.get_stats(),
        }
    
    # 性能指标端点
    @app.get("/metrics", tags=["system"])
    async def get_metrics():
        """获取性能指标"""
        return performance_monitor.get_all_stats()
    
    # SSE连接统计端点
    @app.get("/sse/stats", tags=["system"])
    async def get_sse_stats():
        """获取SSE连接统计"""
        return sse_connection_manager.get_stats()
    
    # Pub/Sub发布统计端点
    @app.get("/pubsub/stats", tags=["system"])
    async def get_pubsub_stats():
        """获取Pub/Sub发布统计"""
        return {
            "publisher": pubsub_publisher.get_stats(),
            "service": {
                "running": data_publisher_service.running,
                "subscriptions": len(data_publisher_service.subscribed_symbols),
            },
        }

    @app.get("/", tags=["system"])
    async def root():
        return {
            "message": "TDX 可转债服务 API",
            "version": "0.1.0",
            "docs": "/docs"
        }

    return app


# 创建应用实例
app = create_app()


if __name__ == "__main__":
    import uvicorn
    settings = get_settings()
    uvicorn.run(
        "main:app",
        host=settings.UVICORN_HOST,
        port=8002,  # 可转债服务使用 8002 端口
        reload=settings.APP_ENV == "development",
    )

