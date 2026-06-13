"""Pancake Redis Plugin — Spring Data Redis 风格

提供 Redis 连接池、多种数据结构操作、JSON/Struct 序列化、注解缓存。

核心组件:
  - RedisConnectionFactory:  连接池管理
  - RedisTemplate:           核心操作模板
  - ValueOperations:         String 键值
  - HashOperations:          Hash 操作（含 Struct 对象映射）
  - ListOperations:          List 操作
  - SetOperations:           Set 操作
  - ZSetOperations:          Sorted Set 操作
  - @Cacheable/@CacheEvict/@CachePut: 注解缓存
  - CacheGuard:              缓存防护（防穿透/雪崩/击穿）
  - @RedisHash:              Struct 对象映射为 Hash
  - Serializer:              JSON/String/Bytes/Struct 序列化器

配置项（YAML）:
  pancake.redis.url:                    redis://localhost:6379
  pancake.redis.db:                     0
  pancake.redis.password:               null
  pancake.redis.key_prefix:             "pancake:"
  pancake.redis.default_ttl:            3600
  pancake.redis.pool.max_connections:   10
  pancake.redis.pool.socket_timeout:    5
  pancake.redis.pool.socket_connect_timeout: 5
  pancake.redis.pool.retry_on_timeout:  true
  pancake.redis.serializer:             json
"""

import logging

from pancake.ovenware import InitAction, check_dependencies

logger = logging.getLogger(__name__)

# 全局 RedisTemplate 实例（供装饰器使用）
_global_template = None


def get_redis_template():
    """获取全局 RedisTemplate 实例"""
    return _global_template


class Main(InitAction):
    """Redis 插件入口

    init_order=2, 在 embed(999) 之前、mybatis(1) 之后加载。
    提供连接池、多种数据结构操作、JSON/Struct 序列化、注解缓存。
    """

    init_order = 2
    build_order = 2

    def __init__(self):
        from pancake.registry import export
        from pancake import settings

        # ── 读取配置 ──────────────────────────────
        url = settings.get("pancake.redis.url", "redis://localhost:6379")
        db = int(settings.get("pancake.redis.db", 0))
        password = settings.get("pancake.redis.password")
        key_prefix = settings.get("pancake.redis.key_prefix", "pancake:")
        default_ttl = int(settings.get("pancake.redis.default_ttl", 3600))
        max_connections = int(settings.get("pancake.redis.pool.max_connections", 10))
        socket_timeout = float(settings.get("pancake.redis.pool.socket_timeout", 5.0))
        socket_connect_timeout = float(settings.get("pancake.redis.pool.socket_connect_timeout", 5.0))
        retry_on_timeout = bool(settings.get("pancake.redis.pool.retry_on_timeout", True))
        serializer_name = settings.get("pancake.redis.serializer", "json")

        # ── 创建连接工厂 ─────────────────────────
        from pancake_redis.connection import RedisConnectionFactory
        factory = RedisConnectionFactory(
            url=url, db=db, password=password,
            max_connections=max_connections,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_connect_timeout,
            retry_on_timeout=retry_on_timeout,
        )

        # ── 创建序列化器 ─────────────────────────
        from pancake_redis.serializer import get_serializer, StructSerializer
        value_serializer = get_serializer(serializer_name)
        if isinstance(value_serializer, StructSerializer):
            # 注册已知的 Struct 类型
            try:
                from pancake.registry import get_all_classes
                for cls_name, cls in get_all_classes().items():
                    value_serializer.register_type(cls)
            except Exception:
                pass

        # ── 创建 RedisTemplate ───────────────────
        from pancake_redis.template import RedisTemplate
        template = RedisTemplate(
            connection_factory=factory,
            value_serializer=value_serializer,
            key_prefix=key_prefix,
            default_ttl=default_ttl,
        )

        # ── 设置全局实例 ─────────────────────────
        global _global_template
        _global_template = template

        # ── 导出核心类 ──────────────────────────
        export(RedisTemplate)
        export(RedisConnectionFactory)

        # 导出 Operations 类
        from pancake_redis.operations import (
            ValueOperations, HashOperations, ListOperations,
            SetOperations, ZSetOperations,
        )
        export(ValueOperations)
        export(HashOperations)
        export(ListOperations)
        export(SetOperations)
        export(ZSetOperations)

        # 导出序列化器
        from pancake_redis.serializer import (
            JsonSerializer, StringSerializer, BytesSerializer,
            StructSerializer, PickleSerializer,
        )
        export(JsonSerializer)
        export(StringSerializer)
        export(BytesSerializer)
        export(StructSerializer)
        export(PickleSerializer)

        # 导出 Hash 映射
        from pancake_redis.hash_mapper import HashMapper, RedisHash
        export(HashMapper)
        export(RedisHash)

        # 导出缓存防护
        from pancake_redis.cache_guard import CacheGuard, RedisLock
        export(CacheGuard)
        export(RedisLock)

        # 导出注解缓存
        from pancake_redis.decorators import Cacheable, CacheEvict, CachePut
        export(Cacheable)
        export(CacheEvict)
        export(CachePut)

        logger.info("Redis 插件已加载")

    def check(self) -> bool:
        return check_dependencies(["redis"], "redis")

    def build(self):
        pass

    async def startup(self):
        """启动时建立连接池"""
        template = _global_template
        if template:
            try:
                await template._get_conn()
                await template.ping()
                logger.info("Redis 连接池已建立")
            except Exception as e:
                logger.warning(f"Redis 连接失败: {e}")

    async def shutdown(self):
        """关闭时释放连接池"""
        template = _global_template
        if template:
            await template.close()
            logger.info("Redis 连接池已关闭")

    async def loop_method(self):
        """连接检测"""
        template = _global_template
        if template is None:
            return
        try:
            ok = await template.ping()
            if ok:
                logger.info("Redis 连接正常")
            else:
                logger.warning("Redis ping 返回 False")
        except Exception as e:
            logger.warning(f"Redis 连接异常: {e}")


__all__ = [
    # 连接
    "RedisConnectionFactory",
    # 模板
    "RedisTemplate",
    "get_redis_template",
    # Operations
    "ValueOperations", "HashOperations", "ListOperations",
    "SetOperations", "ZSetOperations",
    # 序列化
    "JsonSerializer", "StringSerializer", "BytesSerializer",
    "StructSerializer", "PickleSerializer",
    # Hash 映射
    "HashMapper", "RedisHash",
    # 缓存防护
    "CacheGuard", "RedisLock",
    # 注解缓存
    "Cacheable", "CacheEvict", "CachePut",
]
