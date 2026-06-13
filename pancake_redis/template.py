"""RedisTemplate — 核心操作模板

对标 Spring RedisTemplate，提供统一的 Redis 操作入口。
通过 ops_for_*() 方法获取各数据结构的 Operations 实例。
所有操作自动处理 key 前缀和序列化。

使用方法:
    template = RedisTemplate(connection_factory)
    await template.ops_for_value().set("key", "value", ttl=300)
    await template.ops_for_hash().put_all("user:1", {"name": "Alice"})
    async with await template.lock("my_lock", timeout=10):
        # 临界区
        pass
"""

import logging
from typing import Any

logger = logging.getLogger(__name__)


class RedisTemplate:
    """Redis 核心操作模板

    属性:
        connection_factory:  连接工厂
        key_serializer:      key 序列化器
        value_serializer:    value 序列化器（默认 JsonSerializer）
        hash_key_serializer: hash field 序列化器
        hash_value_serializer: hash value 序列化器
        key_prefix:          key 前缀
        default_ttl:         默认过期时间
    """

    def __init__(
        self,
        connection_factory,
        key_serializer=None,
        value_serializer=None,
        hash_key_serializer=None,
        hash_value_serializer=None,
        key_prefix: str = "pancake:",
        default_ttl: int = 3600,
    ):
        from pancake_redis.serializer import StringSerializer, JsonSerializer

        self._factory = connection_factory
        self.key_serializer = key_serializer or StringSerializer()
        self.value_serializer = value_serializer or JsonSerializer()
        self.hash_key_serializer = hash_key_serializer or StringSerializer()
        self.hash_value_serializer = hash_value_serializer or JsonSerializer()
        self.key_prefix = key_prefix
        self.default_ttl = default_ttl
        self._ops_cache = {}

    async def _get_conn(self):
        """获取 Redis 连接"""
        return await self._factory.get_connection()

    def _key(self, key: str) -> str:
        """添加 key 前缀"""
        if key.startswith(self.key_prefix):
            return key
        return f"{self.key_prefix}{key}"

    def _serialize_value(self, value: Any) -> bytes:
        """序列化值"""
        return self.value_serializer.serialize(value)

    def _deserialize_value(self, data) -> Any:
        """反序列化值"""
        if data is None:
            return None
        return self.value_serializer.deserialize(data)

    # ============================================================
    #  Operations 访问器
    # ============================================================

    def ops_for_value(self):
        """获取 ValueOperations（String 键值操作）"""
        if "value" not in self._ops_cache:
            from pancake_redis.operations import ValueOperations
            self._ops_cache["value"] = ValueOperations(self)
        return self._ops_cache["value"]

    def ops_for_hash(self):
        """获取 HashOperations（Hash 操作）"""
        if "hash" not in self._ops_cache:
            from pancake_redis.operations import HashOperations
            self._ops_cache["hash"] = HashOperations(self)
        return self._ops_cache["hash"]

    def ops_for_list(self):
        """获取 ListOperations（List 操作）"""
        if "list" not in self._ops_cache:
            from pancake_redis.operations import ListOperations
            self._ops_cache["list"] = ListOperations(self)
        return self._ops_cache["list"]

    def ops_for_set(self):
        """获取 SetOperations（Set 操作）"""
        if "set" not in self._ops_cache:
            from pancake_redis.operations import SetOperations
            self._ops_cache["set"] = SetOperations(self)
        return self._ops_cache["set"]

    def ops_for_zset(self):
        """获取 ZSetOperations（Sorted Set 操作）"""
        if "zset" not in self._ops_cache:
            from pancake_redis.operations import ZSetOperations
            self._ops_cache["zset"] = ZSetOperations(self)
        return self._ops_cache["zset"]

    # ============================================================
    #  基础操作（Key 级别）
    # ============================================================

    async def delete(self, *keys: str) -> int:
        """删除一个或多个 key"""
        conn = await self._get_conn()
        return await conn.delete(*[self._key(k) for k in keys])

    async def exists(self, key: str) -> bool:
        """检查 key 是否存在"""
        conn = await self._get_conn()
        return bool(await conn.exists(self._key(key)))

    async def expire(self, key: str, seconds: int) -> bool:
        """设置 key 过期时间"""
        conn = await self._get_conn()
        return await conn.expire(self._key(key), seconds)

    async def ttl(self, key: str) -> int:
        """获取 key 剩余过期时间（秒）

        -1: 永不过期, -2: 不存在
        """
        conn = await self._get_conn()
        return await conn.ttl(self._key(key))

    async def persist(self, key: str) -> bool:
        """移除 key 的过期时间"""
        conn = await self._get_conn()
        return await conn.persist(self._key(key))

    async def type(self, key: str) -> str:
        """获取 key 的数据类型"""
        conn = await self._get_conn()
        return await conn.type(self._key(key))

    async def keys(self, pattern: str = "*") -> list[str]:
        """按模式搜索 key（使用 SCAN 避免阻塞）"""
        conn = await self._get_conn()
        prefix_len = len(self.key_prefix)
        result = []
        async for k in conn.scan_iter(match=self._key(pattern)):
            result.append(k[prefix_len:])
        return result

    async def scan(self, cursor: int = 0, match: str = "*", count: int = 10) -> tuple:
        """SCAN 迭代"""
        conn = await self._get_conn()
        new_cursor, keys = await conn.scan(cursor, match=self._key(match), count=count)
        prefix_len = len(self.key_prefix)
        return new_cursor, [k[prefix_len:] for k in keys]

    async def rename(self, key: str, new_key: str) -> bool:
        """重命名 key"""
        conn = await self._get_conn()
        return await conn.rename(self._key(key), self._key(new_key))

    async def rename_if_absent(self, key: str, new_key: str) -> bool:
        """仅当新 key 不存在时重命名"""
        conn = await self._get_conn()
        return await conn.renamenx(self._key(key), self._key(new_key))

    async def clear_prefix(self, prefix: str) -> int:
        """删除指定前缀的所有 key"""
        keys = await self.keys(f"{prefix}*")
        if keys:
            return await self.delete(*keys)
        return 0

    # ============================================================
    #  分布式锁
    # ============================================================

    async def lock(self, name: str, timeout: int = 10, blocking: bool = True,
                   blocking_timeout: int = 10):
        """获取分布式锁

        Args:
            name:             锁名称
            timeout:          锁过期时间（秒）
            blocking:         是否阻塞等待
            blocking_timeout: 最大等待时间（秒）

        Returns:
            RedisLock 实例或 None
        """
        from pancake_redis.cache_guard import RedisLock
        conn = await self._get_conn()
        lock_key = self._key(f"lock:{name}")
        redis_lock = RedisLock(conn, lock_key, timeout=timeout)

        if blocking:
            acquired = await redis_lock.acquire(blocking_timeout=blocking_timeout)
            return redis_lock if acquired else None
        else:
            acquired = await redis_lock.acquire(blocking_timeout=0)
            return redis_lock if acquired else None

    # ============================================================
    #  Pipeline
    # ============================================================

    async def execute_pipeline(self, commands: list[tuple]) -> list:
        """批量执行命令（Pipeline）

        Args:
            commands: 命令列表，每个元素为 (method_name, *args)
                例如 [("set", "key1", "val1"), ("get", "key2")]

        Returns:
            每个命令的执行结果
        """
        conn = await self._get_conn()
        pipe = conn.pipeline()
        for cmd in commands:
            method_name = cmd[0]
            args = cmd[1:]
            method = getattr(pipe, method_name, None)
            if method is None:
                raise ValueError(f"未知 Redis 命令: {method_name}")
            method(*args)
        return await pipe.execute()

    # ============================================================
    #  CacheGuard
    # ============================================================

    def cache_guard(self):
        """获取 CacheGuard 实例"""
        from pancake_redis.cache_guard import CacheGuard
        return CacheGuard(self)

    # ============================================================
    #  连接管理
    # ============================================================

    async def ping(self) -> bool:
        """检测连接是否可用"""
        return await self._factory.ping()

    async def close(self):
        """关闭连接"""
        await self._factory.close()

    @property
    def is_connected(self) -> bool:
        return self._factory.is_connected
