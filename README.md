# pancake-redis

Spring Data Redis 风格的 Pancake Redis 插件，提供连接池、多种数据结构操作、JSON/Struct 序列化、注解缓存。

## 特性

- **连接池管理** — 基于 `redis.asyncio.ConnectionPool`，支持配置池大小、超时等
- **RedisTemplate** — 核心操作模板，对标 Spring `RedisTemplate`
- **五种数据结构操作** — Value / Hash / List / Set / ZSet
- **JSON 序列化** — 默认序列化器，支持 dict/list/基本类型
- **Struct 对象序列化** — 自动处理 dataclass/Struct 对象，含类型信息
- **Hash 对象映射** — `@RedisHash` + `HashMapper`，Struct ↔ Redis Hash
- **注解缓存** — `@Cacheable` / `@CacheEvict` / `@CachePut`
- **缓存防护** — 防穿透（空值缓存）、防雪崩（TTL 抖动）、防击穿（单飞锁）
- **分布式锁** — Lua 脚本原子释放，支持 `async with`

## 安装

```bash
pip install pancake-redis
```

## 配置

```yaml
# src/resource/yaml/redis.yaml
pancake:
  redis:
    url: redis://localhost:6379
    db: 0
    password: null
    key_prefix: "pancake:"
    default_ttl: 3600
    pool:
      max_connections: 10
      socket_timeout: 5
      socket_connect_timeout: 5
      retry_on_timeout: true
    serializer: json          # json | struct | pickle
```

## 使用方法

### 1. String 键值操作

```python
# 零 import，直接使用（embed 插件注入 builtins）
ops = redis_template.ops_for_value()

await ops.set("name", "Alice", ttl=300)
name = await ops.get("name")

await ops.set_if_absent("name", "Bob")  # SETNX
await ops.increment("counter", 1)
await ops.multi_set({"k1": "v1", "k2": "v2"}, ttl=600)
values = await ops.multi_get("k1", "k2")
```

### 2. Hash 操作

```python
ops = redis_template.ops_for_hash()

await ops.put("user:1", "name", "Alice")
await ops.put_all("user:1", {"name": "Alice", "age": "18"})
name = await ops.get("user:1", "name")
user = await ops.get_all("user:1")
await ops.delete("user:1", "age")
count = await ops.size("user:1")
```

### 3. Struct 对象 ↔ Hash

```python
from dataclasses import dataclass
from pancake.base import Struct

@RedisHash("user:{id}")
@dataclass
class User(Struct):
    id: int = None
    name: str = None
    age: int = None

ops = redis_template.ops_for_hash()

# 存储对象
user = User(id=1, name="Alice", age=18)
await ops.put_object("user:1", user)

# 读取对象
user = await ops.get_object("user:1", User)

# 使用 @RedisHash 自动 key
await ops.put_object_with_key(user)
```

### 4. JSON 存储

```python
ops = redis_template.ops_for_value()

await ops.set_json("config", {"debug": True, "port": 8080}, ttl=3600)
config = await ops.get_json("config")
```

### 5. List 操作

```python
ops = redis_template.ops_for_list()

await ops.left_push("queue", "task1", "task2")
await ops.right_push("queue", "task3")
task = await ops.left_pop("queue")
items = await ops.range("queue", 0, -1)
length = await ops.size("queue")
```

### 6. Set 操作

```python
ops = redis_template.ops_for_set()

await ops.add("tags", "python", "redis", "pancake")
members = await ops.members("tags")
is_member = await ops.is_member("tags", "python")
common = await ops.intersect("tags1", "tags2")
```

### 7. Sorted Set 操作

```python
ops = redis_template.ops_for_zset()

await ops.add("ranking", "Alice", 100)
await ops.add("ranking", "Bob", 80)
await ops.increment_score("ranking", "Alice", 10)
top = await ops.reverse_range("ranking", 0, 9, with_scores=True)
rank = await ops.rank("ranking", "Alice")
```

### 8. 注解缓存

```python
@Cacheable(key="user:{user_id}", ttl=300)
async def get_user(user_id: int):
    return await db.query(user_id)

@CacheEvict(key="user:{user_id}")
async def delete_user(user_id: int):
    await db.delete(user_id)

@CachePut(key="user:{user_id}", ttl=600)
async def update_user(user_id: int, name: str):
    return await db.update(user_id, name=name)
```

### 9. 分布式锁

```python
lock = await redis_template.lock("my_lock", timeout=10)
if lock:
    try:
        # 临界区
        pass
    finally:
        await lock.release()

# 或使用 async with
async with await redis_template.lock("my_lock", timeout=10):
    # 临界区
    pass
```

### 10. Key 级别操作

```python
await redis_template.delete("key1", "key2")
exists = await redis_template.exists("key1")
await redis_template.expire("key1", 300)
remaining = await redis_template.ttl("key1")
keys = await redis_template.keys("user:*")
await redis_template.rename("old_key", "new_key")
```

### 11. Pipeline 批量执行

```python
results = await redis_template.execute_pipeline([
    ("set", "k1", "v1"),
    ("set", "k2", "v2"),
    ("get", "k1"),
])
```

## 序列化器

| 序列化器 | 说明 | 适用场景 |
|----------|------|----------|
| `JsonSerializer` | JSON 序列化（默认） | dict/list/基本类型 |
| `StringSerializer` | 字符串序列化 | 纯文本 |
| `BytesSerializer` | 字节透传 | 二进制数据 |
| `StructSerializer` | Struct 序列化（含类型信息） | dataclass 对象 |
| `PickleSerializer` | Python pickle（兜底） | 任意对象 |

## 架构

```
RedisConnectionFactory  →  连接池管理
RedisTemplate           →  核心操作模板
├── ValueOperations     →  String 键值
├── HashOperations      →  Hash 操作
├── ListOperations      →  List 操作
├── SetOperations       →  Set 操作
└── ZSetOperations      →  Sorted Set 操作
Serializer              →  序列化/反序列化
HashMapper              →  Struct ↔ Hash 映射
CacheGuard              →  缓存防护
@Cacheable/@CacheEvict  →  注解缓存
RedisLock               →  分布式锁
```
