"""缓存注解 — @Cacheable / @CacheEvict / @CachePut

对标 Spring Cache 注解：
  - @Cacheable:  先查缓存，命中则返回，未命中则执行函数并缓存结果
  - @CacheEvict: 执行函数后删除缓存
  - @CachePut:   执行函数并更新缓存（无论是否命中）

key 支持 {param} 占位符，从函数参数自动填充。

使用方法:
    @Cacheable(key="user:{user_id}", ttl=300)
    async def get_user(user_id: int):
        return await db.query(user_id)

    @CacheEvict(key="user:{user_id}")
    async def delete_user(user_id: int):
        await db.delete(user_id)

    @CachePut(key="user:{user_id}", ttl=600)
    async def update_user(user_id: int, name: str):
        return await db.update(user_id, name=name)
"""

import asyncio
import functools
import hashlib
import inspect
import logging
from typing import Any

logger = logging.getLogger(__name__)


def _get_template():
    """获取全局 RedisTemplate 实例"""
    from pancake_redis import _global_template
    if _global_template is None:
        logger.warning("RedisTemplate 未初始化，缓存装饰器将跳过缓存")
    return _global_template


def _build_cache_key(key_pattern: str, func, args, kwargs) -> str:
    """构建缓存 key

    支持 {param} 占位符从函数参数中提取值。
    未提供 key 时，自动生成: prefix:func_name:param_hash
    """
    if key_pattern:
        # 获取函数签名，映射参数名
        sig = inspect.signature(func)
        bound = sig.bind_partial(*args, **kwargs)
        bound.apply_defaults()
        params = {k: v for k, v in bound.arguments.items() if k != "self"}
        try:
            return key_pattern.format(**params)
        except (KeyError, IndexError):
            logger.warning(f"缓存 key 填充失败: {key_pattern}, params={params}")
            return key_pattern

    # 自动生成 key
    func_name = func.__qualname__
    param_str = f"{args}:{kwargs}"
    param_hash = hashlib.md5(param_str.encode()).hexdigest()[:8]
    return f"cache:{func_name}:{param_hash}"


def Cacheable(key: str = None, ttl: int = None, prefix: str = "cache",
              null_ttl: int = 30, jitter: int = 0, protect_breakdown: bool = True):
    """@Cacheable — 先查缓存，命中返回，未命中执行函数并缓存

    内置三重防护：
    - 防穿透：函数返回 None 时，缓存空值标记 null_ttl 秒
    - 防雪崩：jitter > 0 时，TTL 加随机偏移
    - 防击穿：protect_breakdown=True 时，用锁防止并发回源

    Args:
        key:               缓存 key 模板，支持 {param} 占位符
        ttl:               缓存过期时间（秒）
        prefix:            key 前缀（自动生成 key 时使用）
        null_ttl:          空值缓存时间（秒）
        jitter:            TTL 随机偏移上限（秒）
        protect_breakdown: 是否防击穿
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            template = _get_template()
            if template is None:
                return await func(*args, **kwargs) if asyncio.iscoroutinefunction(func) else func(*args, **kwargs)

            cache_key = _build_cache_key(key, func, args, kwargs)

            guard = template.cache_guard()

            async def loader():
                if asyncio.iscoroutinefunction(func):
                    return await func(*args, **kwargs)
                return func(*args, **kwargs)

            return await guard.get_or_load(
                cache_key, loader,
                ttl=ttl, null_ttl=null_ttl,
                jitter=jitter, protect_breakdown=protect_breakdown,
            )

        wrapper._cache_key = key
        wrapper._cache_ttl = ttl
        return wrapper
    return decorator


def CacheEvict(key: str = None, all_entries: bool = False, prefix: str = "cache"):
    """@CacheEvict — 执行函数后删除缓存

    Args:
        key:         缓存 key 模板，支持 {param} 占位符
        all_entries: 是否清除所有缓存（以 prefix 开头的所有 key）
        prefix:      key 前缀（all_entries=True 时使用）
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            template = _get_template()

            # 先执行函数
            if asyncio.iscoroutinefunction(func):
                result = await func(*args, **kwargs)
            else:
                result = func(*args, **kwargs)

            # 删除缓存
            if template is not None:
                if all_entries:
                    count = await template.clear_prefix(prefix)
                    logger.debug(f"清除缓存: {prefix}* ({count} 个)")
                else:
                    cache_key = _build_cache_key(key, func, args, kwargs)
                    conn = await template._get_conn()
                    await conn.delete(template._key(cache_key))
                    logger.debug(f"清除缓存: {cache_key}")

            return result

        wrapper._cache_evict_key = key
        return wrapper
    return decorator


def CachePut(key: str = None, ttl: int = None, prefix: str = "cache"):
    """@CachePut — 执行函数并更新缓存（无论是否命中）

    与 @Cacheable 的区别：@CachePut 每次都执行函数并更新缓存，
    @Cacheable 在缓存命中时直接返回不执行函数。

    Args:
        key:    缓存 key 模板，支持 {param} 占位符
        ttl:    缓存过期时间（秒）
        prefix: key 前缀（自动生成 key 时使用）
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            template = _get_template()

            # 执行函数
            if asyncio.iscoroutinefunction(func):
                result = await func(*args, **kwargs)
            else:
                result = func(*args, **kwargs)

            # 更新缓存
            if template is not None:
                cache_key = _build_cache_key(key, func, args, kwargs)
                value_ops = template.ops_for_value()
                await value_ops.set(cache_key, result, ttl=ttl)
                logger.debug(f"缓存更新: {cache_key}")

            return result

        wrapper._cache_put_key = key
        wrapper._cache_put_ttl = ttl
        return wrapper
    return decorator
