"""缓存防护 — 防穿透 / 防雪崩 / 防击穿 + 分布式锁

CacheGuard 对标 Spring Cache 的缓存防护机制：
  - 防穿透：查询不存在的数据时，缓存空值标记，短 TTL
  - 防雪崩：TTL 加随机偏移，避免同时过期
  - 防击穿：热 key 过期时，用锁保证只有一个请求回源

RedisLock 分布式锁：
  - 基于 SET NX EX 实现
  - Lua 脚本保证原子释放
  - 支持 async with 上下文管理器
"""

import asyncio
import logging
import secrets
from typing import Any, Callable

logger = logging.getLogger(__name__)

# 空值标记，防止缓存穿透
_NULL_PLACEHOLDER = "__PANCAKE_NULL__"

# 单飞锁，防止缓存击穿
_singleflight_locks: dict[str, asyncio.Lock] = {}


class CacheGuard:
    """缓存防护工具

    使用方法:
        guard = CacheGuard(redis_template)
        result = await guard.get_or_load(
            "user:1",
            loader=lambda: db.query_user(1),
            ttl=300, null_ttl=30, jitter=60
        )
    """

    def __init__(self, template):
        self._template = template

    async def get_or_load(
        self,
        key: str,
        loader: Callable,
        ttl: int = None,
        null_ttl: int = 30,
        jitter: int = 0,
        protect_breakdown: bool = True,
    ) -> Any:
        """获取缓存，未命中则调用 loader 回源

        Args:
            key:                缓存 key
            loader:             回源函数（async 或 sync）
            ttl:                缓存过期时间（秒）
            null_ttl:           空值缓存时间（秒），防止穿透
            jitter:             TTL 随机偏移上限（秒），防止雪崩
            protect_breakdown:  是否防击穿（单飞锁）

        Returns:
            缓存值或 loader 返回值
        """
        value_ops = self._template.ops_for_value()

        # 1. 先查缓存
        data = await value_ops.get(key)

        # 命中空值标记
        if data == _NULL_PLACEHOLDER:
            logger.debug(f"缓存空值命中: {key}")
            return None

        # 命中正常值
        if data is not None:
            logger.debug(f"缓存命中: {key}")
            return data

        # 2. 未命中，准备回源
        if protect_breakdown:
            lock_key = f"_sf:{key}"
            lock = _singleflight_locks.setdefault(lock_key, asyncio.Lock())

            try:
                async with lock:
                    # 双重检查
                    data = await value_ops.get(key)
                    if data == _NULL_PLACEHOLDER:
                        return None
                    if data is not None:
                        return data

                    result = await self._call_loader(loader)
                    await self._store(key, result, ttl, null_ttl, jitter)
                    return result
            finally:
                _singleflight_locks.pop(lock_key, None)
        else:
            result = await self._call_loader(loader)
            await self._store(key, result, ttl, null_ttl, jitter)
            return result

    async def _call_loader(self, loader: Callable) -> Any:
        """调用回源函数"""
        if asyncio.iscoroutinefunction(loader):
            return await loader()
        return loader()

    async def _store(self, key: str, result: Any, ttl: int, null_ttl: int, jitter: int):
        """存储结果到缓存"""
        import random

        value_ops = self._template.ops_for_value()
        actual_ttl = ttl

        if actual_ttl and jitter > 0:
            actual_ttl = actual_ttl + random.randint(0, jitter - 1)

        if result is None:
            await value_ops.set(key, _NULL_PLACEHOLDER, ttl=null_ttl)
            logger.debug(f"缓存空值写入: {key} (ttl={null_ttl}s)")
        else:
            await value_ops.set(key, result, ttl=actual_ttl)
            logger.debug(f"缓存写入: {key} (ttl={actual_ttl}s)")

    async def invalidate(self, key: str) -> None:
        """主动失效缓存"""
        value_ops = self._template.ops_for_value()
        conn = await self._template._get_conn()
        await conn.delete(self._template._key(key))

    async def invalidate_pattern(self, pattern: str) -> int:
        """按模式失效缓存"""
        conn = await self._template._get_conn()
        prefix = self._template.key_prefix
        full_pattern = f"{prefix}{pattern}"
        count = 0
        async for k in conn.scan_iter(match=full_pattern):
            await conn.delete(k)
            count += 1
        return count


class RedisLock:
    """分布式锁

    使用方法:
        lock = RedisLock(conn, "lock:my_resource", timeout=10)
        async with lock:
            # 临界区
            pass

        # 或手动控制
        acquired = await lock.acquire(blocking_timeout=5)
        if acquired:
            try:
                # 临界区
                pass
            finally:
                await lock.release()
    """

    def __init__(self, conn, key: str, timeout: int = 10):
        self._conn = conn
        self._key = key
        self._timeout = timeout
        self._token = None

    async def acquire(self, blocking_timeout: int = 10) -> bool:
        """获取锁

        Args:
            blocking_timeout: 最大等待时间（秒），0 表示不等待
        """
        self._token = secrets.token_hex(16)
        end_time = asyncio.get_event_loop().time() + blocking_timeout

        while True:
            if await self._conn.set(self._key, self._token, nx=True, ex=self._timeout):
                return True
            if asyncio.get_event_loop().time() >= end_time:
                return False
            await asyncio.sleep(0.05)

    async def release(self) -> None:
        """释放锁（Lua 脚本保证原子性）"""
        if self._token:
            lua = """
            if redis.call("get", KEYS[1]) == ARGV[1] then
                return redis.call("del", KEYS[1])
            else
                return 0
            end
            """
            await self._conn.eval(lua, 1, self._key, self._token)
            self._token = None

    async def __aenter__(self):
        acquired = await self.acquire()
        if not acquired:
            raise TimeoutError(f"获取锁超时: {self._key}")
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.release()
