"""Redis 数据结构操作 — Value / Hash / List / Set / ZSet

对标 Spring Data Redis 的 Operations 体系：
  - ValueOperations:  String 键值操作
  - HashOperations:   Hash 操作（含 Struct 对象映射）
  - ListOperations:   List 操作
  - SetOperations:    Set 操作
  - ZSetOperations:   Sorted Set 操作

每个 Operations 类通过 RedisTemplate 持有连接工厂和序列化器引用，
所有方法自动处理 key 前缀和序列化。
"""

import logging
from dataclasses import is_dataclass
from typing import Any

logger = logging.getLogger(__name__)


class _BaseOperations:
    """Operations 基类"""

    def __init__(self, template):
        self._template = template

    async def _conn(self):
        return await self._template._get_conn()

    def _key(self, key: str) -> str:
        return self._template._key(key)

    async def _serialize(self, value: Any) -> bytes:
        return self._template._serialize_value(value)

    async def _deserialize(self, data) -> Any:
        return self._template._deserialize_value(data)


class ValueOperations(_BaseOperations):
    """String 键值操作

    使用方法:
        ops = redis_template.ops_for_value()
        await ops.set("name", "Alice", ttl=300)
        name = await ops.get("name")
    """

    async def get(self, key: str) -> Any:
        """获取值"""
        conn = await self._conn()
        data = await conn.get(self._key(key))
        return await self._deserialize(data)

    async def set(self, key: str, value: Any, ttl: int = None) -> None:
        """设置值，可选过期时间（秒）"""
        conn = await self._conn()
        k = self._key(key)
        v = await self._serialize(value)
        if ttl is None:
            ttl = self._template.default_ttl
        if ttl and ttl > 0:
            await conn.set(k, v, ex=ttl)
        else:
            await conn.set(k, v)

    async def set_if_absent(self, key: str, value: Any, ttl: int = None) -> bool:
        """SETNX — 仅当 key 不存在时设置"""
        conn = await self._conn()
        k = self._key(key)
        v = await self._serialize(value)
        if ttl and ttl > 0:
            result = await conn.set(k, v, ex=ttl, nx=True)
        else:
            result = await conn.set(k, v, nx=True)
        return bool(result)

    async def get_and_set(self, key: str, value: Any) -> Any:
        """GETSET — 设置新值并返回旧值"""
        conn = await self._conn()
        old = await conn.getset(self._key(key), await self._serialize(value))
        return await self._deserialize(old)

    async def increment(self, key: str, delta: int = 1) -> int:
        """自增"""
        conn = await self._conn()
        return await conn.incrby(self._key(key), delta)

    async def decrement(self, key: str, delta: int = 1) -> int:
        """自减"""
        conn = await self._conn()
        return await conn.decrby(self._key(key), delta)

    async def append(self, key: str, value: str) -> int:
        """追加字符串"""
        conn = await self._conn()
        return await conn.append(self._key(key), value)

    async def get_range(self, key: str, start: int, end: int) -> str:
        """获取子字符串"""
        conn = await self._conn()
        return await conn.getrange(self._key(key), start, end)

    async def set_range(self, key: str, offset: int, value: str) -> int:
        """从偏移量开始覆盖写入"""
        conn = await self._conn()
        return await conn.setrange(self._key(key), offset, value)

    async def strlen(self, key: str) -> int:
        """获取字符串长度"""
        conn = await self._conn()
        return await conn.strlen(self._key(key))

    async def multi_get(self, *keys: str) -> list:
        """批量获取"""
        conn = await self._conn()
        raw_keys = [self._key(k) for k in keys]
        values = await conn.mget(*raw_keys)
        return [await self._deserialize(v) for v in values]

    async def multi_set(self, mapping: dict[str, Any], ttl: int = None) -> None:
        """批量设置"""
        conn = await self._conn()
        raw = {self._key(k): await self._serialize(v) for k, v in mapping.items()}
        await conn.mset(raw)
        if ttl and ttl > 0:
            for k in raw:
                await conn.expire(k, ttl)

    async def get_json(self, key: str) -> Any:
        """获取 JSON 对象（自动反序列化）"""
        return await self.get(key)

    async def set_json(self, key: str, value: Any, ttl: int = None) -> None:
        """存储 JSON 对象（自动序列化）"""
        await self.set(key, value, ttl)


class HashOperations(_BaseOperations):
    """Hash 操作

    使用方法:
        ops = redis_template.ops_for_hash()
        await ops.put("user:1", "name", "Alice")
        name = await ops.get("user:1", "name")

        # Struct 对象支持
        await ops.put_object("user:1", User(id=1, name="Alice"))
        user = await ops.get_object("user:1", User)
    """

    async def get(self, key: str, field: str) -> Any:
        """获取 hash 字段值"""
        conn = await self._conn()
        data = await conn.hget(self._key(key), field)
        return await self._deserialize(data)

    async def put(self, key: str, field: str, value: Any) -> int:
        """设置 hash 字段"""
        conn = await self._conn()
        v = await self._serialize(value)
        return await conn.hset(self._key(key), field, v)

    async def put_all(self, key: str, mapping: dict[str, Any]) -> int:
        """批量设置 hash 字段"""
        conn = await self._conn()
        raw = {k: await self._serialize(v) for k, v in mapping.items()}
        return await conn.hset(self._key(key), mapping=raw)

    async def delete(self, key: str, *fields: str) -> int:
        """删除 hash 字段"""
        conn = await self._conn()
        return await conn.hdel(self._key(key), *fields)

    async def get_all(self, key: str) -> dict:
        """获取 hash 所有字段"""
        conn = await self._conn()
        raw = await conn.hgetall(self._key(key))
        result = {}
        for k, v in raw.items():
            result[k] = await self._deserialize(v)
        return result

    async def keys(self, key: str) -> list[str]:
        """获取 hash 所有字段名"""
        conn = await self._conn()
        return await conn.hkeys(self._key(key))

    async def values(self, key: str) -> list:
        """获取 hash 所有值"""
        conn = await self._conn()
        raw = await conn.hvals(self._key(key))
        return [await self._deserialize(v) for v in raw]

    async def has_key(self, key: str, field: str) -> bool:
        """检查 hash 字段是否存在"""
        conn = await self._conn()
        return bool(await conn.hexists(self._key(key), field))

    async def increment(self, key: str, field: str, delta: int = 1) -> int:
        """hash 字段自增"""
        conn = await self._conn()
        return await conn.hincrby(self._key(key), field, delta)

    async def size(self, key: str) -> int:
        """获取 hash 字段数量"""
        conn = await self._conn()
        return await conn.hlen(self._key(key))

    # ── Struct 对象支持 ──────────────────────────

    async def put_object(self, key: str, obj: Any) -> int:
        """将 Struct/dataclass 对象存入 Hash

        使用 HashMapper 将对象字段展平为 hash 字段。
        """
        from pancake_redis.hash_mapper import HashMapper
        mapper = HashMapper()
        data = mapper.to_hash(obj)
        return await self.put_all(key, data)

    async def get_object(self, key: str, cls: type) -> Any:
        """从 Hash 还原 Struct/dataclass 对象

        Args:
            key: Hash key
            cls: 目标 dataclass 类
        """
        from pancake_redis.hash_mapper import HashMapper
        mapper = HashMapper()
        data = await self.get_all(key)
        if not data:
            return None
        return mapper.from_hash(data, cls)

    async def put_object_with_key(self, obj: Any) -> str:
        """使用 @RedisHash 装饰器定义的 key 模式存储对象

        Returns:
            实际写入的 Hash key
        """
        from pancake_redis.hash_mapper import HashMapper
        mapper = HashMapper()
        key = mapper.get_key(obj)
        data = mapper.to_hash(obj)
        await self.put_all(key, data)
        return key

    async def get_object_by_key(self, key: str, cls: type) -> Any:
        """get_object 的别名"""
        return await self.get_object(key, cls)


class ListOperations(_BaseOperations):
    """List 操作

    使用方法:
        ops = redis_template.ops_for_list()
        await ops.left_push("queue", "task1", "task2")
        task = await ops.left_pop("queue")
    """

    async def left_push(self, key: str, *values: Any) -> int:
        """左侧推入"""
        conn = await self._conn()
        serialized = [await self._serialize(v) for v in values]
        return await conn.lpush(self._key(key), *serialized)

    async def right_push(self, key: str, *values: Any) -> int:
        """右侧推入"""
        conn = await self._conn()
        serialized = [await self._serialize(v) for v in values]
        return await conn.rpush(self._key(key), *serialized)

    async def left_pop(self, key: str) -> Any:
        """左侧弹出"""
        conn = await self._conn()
        data = await conn.lpop(self._key(key))
        return await self._deserialize(data)

    async def right_pop(self, key: str) -> Any:
        """右侧弹出"""
        conn = await self._conn()
        data = await conn.rpop(self._key(key))
        return await self._deserialize(data)

    async def range(self, key: str, start: int = 0, end: int = -1) -> list:
        """获取列表范围"""
        conn = await self._conn()
        raw = await conn.lrange(self._key(key), start, end)
        return [await self._deserialize(v) for v in raw]

    async def index(self, key: str, index: int) -> Any:
        """按索引获取元素"""
        conn = await self._conn()
        data = await conn.lindex(self._key(key), index)
        return await self._deserialize(data)

    async def size(self, key: str) -> int:
        """获取列表长度"""
        conn = await self._conn()
        return await conn.llen(self._key(key))

    async def set_at(self, key: str, index: int, value: Any) -> None:
        """按索引设置元素"""
        conn = await self._conn()
        await conn.lset(self._key(key), index, await self._serialize(value))

    async def trim(self, key: str, start: int, end: int) -> None:
        """裁剪列表"""
        conn = await self._conn()
        await conn.ltrim(self._key(key), start, end)

    async def remove(self, key: str, count: int, value: Any) -> int:
        """移除指定值的元素

        count > 0: 从头到尾移除 count 个
        count < 0: 从尾到头移除 |count| 个
        count = 0: 移除所有
        """
        conn = await self._conn()
        return await conn.lrem(self._key(key), count, await self._serialize(value))

    async def left_push_before(self, key: str, pivot: Any, value: Any) -> int:
        """在 pivot 元素前插入"""
        conn = await self._conn()
        return await conn.linsert(
            self._key(key), "BEFORE",
            await self._serialize(pivot), await self._serialize(value)
        )

    async def right_push_after(self, key: str, pivot: Any, value: Any) -> int:
        """在 pivot 元素后插入"""
        conn = await self._conn()
        return await conn.linsert(
            self._key(key), "AFTER",
            await self._serialize(pivot), await self._serialize(value)
        )


class SetOperations(_BaseOperations):
    """Set 操作

    使用方法:
        ops = redis_template.ops_for_set()
        await ops.add("tags", "python", "redis")
        members = await ops.members("tags")
    """

    async def add(self, key: str, *members: Any) -> int:
        """添加集合成员"""
        conn = await self._conn()
        serialized = [await self._serialize(m) for m in members]
        return await conn.sadd(self._key(key), *serialized)

    async def remove(self, key: str, *members: Any) -> int:
        """删除集合成员"""
        conn = await self._conn()
        serialized = [await self._serialize(m) for m in members]
        return await conn.srem(self._key(key), *serialized)

    async def members(self, key: str) -> set:
        """获取集合所有成员"""
        conn = await self._conn()
        raw = await conn.smembers(self._key(key))
        return {await self._deserialize(m) for m in raw}

    async def is_member(self, key: str, member: Any) -> bool:
        """检查是否是集合成员"""
        conn = await self._conn()
        return bool(await conn.sismember(self._key(key), await self._serialize(member)))

    async def size(self, key: str) -> int:
        """获取集合大小"""
        conn = await self._conn()
        return await conn.scard(self._key(key))

    async def pop(self, key: str) -> Any:
        """随机弹出一个成员"""
        conn = await self._conn()
        data = await conn.spop(self._key(key))
        return await self._deserialize(data)

    async def random_members(self, key: str, count: int = 1) -> list:
        """随机获取成员（不删除）"""
        conn = await self._conn()
        raw = await conn.srandmember(self._key(key), count)
        return [await self._deserialize(m) for m in raw]

    async def intersect(self, key: str, other_key: str) -> set:
        """交集"""
        conn = await self._conn()
        raw = await conn.sinter(self._key(key), self._key(other_key))
        return {await self._deserialize(m) for m in raw}

    async def union(self, key: str, other_key: str) -> set:
        """并集"""
        conn = await self._conn()
        raw = await conn.sunion(self._key(key), self._key(other_key))
        return {await self._deserialize(m) for m in raw}

    async def difference(self, key: str, other_key: str) -> set:
        """差集"""
        conn = await self._conn()
        raw = await conn.sdiff(self._key(key), self._key(other_key))
        return {await self._deserialize(m) for m in raw}

    async def intersect_and_store(self, dest: str, key: str, other_key: str) -> int:
        """交集并存储"""
        conn = await self._conn()
        return await conn.sinterstore(self._key(dest), self._key(key), self._key(other_key))

    async def union_and_store(self, dest: str, key: str, other_key: str) -> int:
        """并集并存储"""
        conn = await self._conn()
        return await conn.sunionstore(self._key(dest), self._key(key), self._key(other_key))

    async def difference_and_store(self, dest: str, key: str, other_key: str) -> int:
        """差集并存储"""
        conn = await self._conn()
        return await conn.sdiffstore(self._key(dest), self._key(key), self._key(other_key))


class ZSetOperations(_BaseOperations):
    """Sorted Set 操作

    使用方法:
        ops = redis_template.ops_for_zset()
        await ops.add("ranking", "Alice", 100)
        await ops.add("ranking", "Bob", 80)
        top = await ops.reverse_range("ranking", 0, -1)
    """

    async def add(self, key: str, member: Any, score: float) -> int:
        """添加成员（带分数）"""
        conn = await self._conn()
        return await conn.zadd(self._key(key), {await self._serialize(member): score})

    async def remove(self, key: str, *members: Any) -> int:
        """删除成员"""
        conn = await self._conn()
        serialized = [await self._serialize(m) for m in members]
        return await conn.zrem(self._key(key), *serialized)

    async def increment_score(self, key: str, member: Any, delta: float) -> float:
        """增加成员分数"""
        conn = await self._conn()
        return await conn.zincrby(self._key(key), delta, await self._serialize(member))

    async def rank(self, key: str, member: Any) -> int | None:
        """获取成员排名（升序，从 0 开始）"""
        conn = await self._conn()
        return await conn.zrank(self._key(key), await self._serialize(member))

    async def reverse_rank(self, key: str, member: Any) -> int | None:
        """获取成员排名（降序）"""
        conn = await self._conn()
        return await conn.zrevrank(self._key(key), await self._serialize(member))

    async def range(self, key: str, start: int = 0, end: int = -1,
                    with_scores: bool = False) -> list:
        """获取范围成员（升序）"""
        conn = await self._conn()
        raw = await conn.zrange(self._key(key), start, end, withscores=with_scores)
        if with_scores:
            return [(await self._deserialize(m), s) for m, s in raw]
        return [await self._deserialize(m) for m in raw]

    async def reverse_range(self, key: str, start: int = 0, end: int = -1,
                            with_scores: bool = False) -> list:
        """获取范围成员（降序）"""
        conn = await self._conn()
        raw = await conn.zrevrange(self._key(key), start, end, withscores=with_scores)
        if with_scores:
            return [(await self._deserialize(m), s) for m, s in raw]
        return [await self._deserialize(m) for m in raw]

    async def range_by_score(self, key: str, min: float = "-inf", max: float = "+inf",
                             start: int = None, num: int = None,
                             with_scores: bool = False) -> list:
        """按分数范围获取成员（升序）"""
        conn = await self._conn()
        raw = await conn.zrangebyscore(
            self._key(key), min, max,
            start=start, num=num, withscores=with_scores
        )
        if with_scores:
            return [(await self._deserialize(m), s) for m, s in raw]
        return [await self._deserialize(m) for m in raw]

    async def reverse_range_by_score(self, key: str, max: float = "+inf", min: float = "-inf",
                                     start: int = None, num: int = None,
                                     with_scores: bool = False) -> list:
        """按分数范围获取成员（降序）"""
        conn = await self._conn()
        raw = await conn.zrevrangebyscore(
            self._key(key), max, min,
            start=start, num=num, withscores=with_scores
        )
        if with_scores:
            return [(await self._deserialize(m), s) for m, s in raw]
        return [await self._deserialize(m) for m in raw]

    async def score(self, key: str, member: Any) -> float | None:
        """获取成员分数"""
        conn = await self._conn()
        return await conn.zscore(self._key(key), await self._serialize(member))

    async def size(self, key: str) -> int:
        """获取成员数量"""
        conn = await self._conn()
        return await conn.zcard(self._key(key))

    async def count(self, key: str, min: float, max: float) -> int:
        """统计分数范围内的成员数量"""
        conn = await self._conn()
        return await conn.zcount(self._key(key), min, max)

    async def remove_range_by_rank(self, key: str, start: int, end: int) -> int:
        """按排名范围删除"""
        conn = await self._conn()
        return await conn.zremrangebyrank(self._key(key), start, end)

    async def remove_range_by_score(self, key: str, min: float, max: float) -> int:
        """按分数范围删除"""
        conn = await self._conn()
        return await conn.zremrangebyscore(self._key(key), min, max)
