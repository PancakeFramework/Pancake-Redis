"""Struct ↔ Hash 映射 — 将 dataclass/Struct 对象映射为 Redis Hash

对标 Spring Data Redis 的 HashMapper / @RedisHash。

使用方法:
    @RedisHash("user")
    @dataclass
    class User(Struct):
        id: int = None
        name: str = None

    mapper = HashMapper()
    data = mapper.to_hash(User(id=1, name="Alice"))
    # → {"id": "1", "name": "Alice"}

    user = mapper.from_hash({"id": "1", "name": "Alice"}, User)
    # → User(id=1, name="Alice")
"""

import json
import logging
from dataclasses import fields, is_dataclass
from typing import Any

logger = logging.getLogger(__name__)


def RedisHash(key: str = None, keyspace: str = None):
    """@RedisHash — 标记 Struct/dataclass 类，定义 Redis Hash 的 key 模式

    Args:
        key:         Hash key 模式，如 "user:{id}"（支持 {field} 占位符）
        keyspace:    key 前缀，与 key 拼接使用

    用法:
        @RedisHash("user:{id}")
        @dataclass
        class User(Struct):
            id: int = None
            name: str = None

        # keyspace 方式
        @RedisHash(keyspace="user")
        @dataclass
        class User(Struct):
            id: int = None
    """
    def decorator(cls):
        if key:
            cls._redis_key = key
        elif keyspace:
            cls._redis_key = f"{keyspace}:{{id}}"
        else:
            cls._redis_key = f"{cls.__name__.lower()}:{{id}}"
        return cls
    return decorator


class HashMapper:
    """Struct ↔ Hash 映射器

    自动处理 dataclass 字段的序列化/反序列化：
    - 基本类型 (str, int, float, bool) → 字符串
    - None → 不写入 hash
    - 嵌套对象 → JSON 字符串
    - list/dict → JSON 字符串
    """

    def to_hash(self, obj: Any) -> dict[str, str]:
        """将 dataclass 实例转为 Redis Hash 字典

        Args:
            obj: dataclass 实例

        Returns:
            dict[str, str] — 所有字段值转为字符串，None 字段跳过
        """
        if not is_dataclass(obj) or isinstance(obj, type):
            raise TypeError(f"期望 dataclass 实例，得到 {type(obj)}")

        result = {}
        for f in fields(obj):
            value = getattr(obj, f.name)
            if value is None:
                continue
            result[f.name] = self._to_str(value)
        return result

    def from_hash(self, data: dict[str, str], cls: type) -> Any:
        """将 Redis Hash 字典还原为 dataclass 实例

        Args:
            data: Redis Hash 字典（值为字符串）
            cls:  目标 dataclass 类

        Returns:
            cls 的实例
        """
        if not is_dataclass(cls):
            raise TypeError(f"期望 dataclass 类，得到 {cls}")

        kwargs = {}
        for f in fields(cls):
            raw = data.get(f.name)
            if raw is None:
                continue
            kwargs[f.name] = self._from_str(raw, f.type)
        return cls(**kwargs)

    def get_key(self, obj: Any) -> str:
        """根据 @RedisHash 装饰器生成 Hash key

        从对象的 _redis_key 模板中填充 {field} 占位符。
        """
        key_pattern = getattr(type(obj), "_redis_key", None)
        if key_pattern is None:
            raise ValueError(f"类 {type(obj).__name__} 未使用 @RedisHash 装饰")

        # 填充占位符
        try:
            return key_pattern.format(**{f.name: getattr(obj, f.name) for f in fields(obj)})
        except (KeyError, AttributeError) as e:
            logger.warning(f"填充 RedisHash key 失败: {e}")
            return key_pattern

    def _to_str(self, value: Any) -> str:
        """将 Python 值转为字符串"""
        if isinstance(value, str):
            return value
        if isinstance(value, bool):
            return "1" if value else "0"
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, (list, dict)):
            return json.dumps(value, ensure_ascii=False, default=str)
        if is_dataclass(value) and not isinstance(value, type):
            # 嵌套 dataclass → JSON
            return json.dumps(
                {f.name: getattr(value, f.name) for f in fields(value)},
                ensure_ascii=False, default=str
            )
        return str(value)

    def _from_str(self, raw: str, target_type: type) -> Any:
        """将字符串还原为目标类型"""
        # 类型注解可能是字符串（forward ref），需要解析
        type_name = target_type if isinstance(target_type, str) else getattr(target_type, "__name__", str)

        try:
            if target_type is int or type_name == "int":
                return int(raw)
            if target_type is float or type_name == "float":
                return float(raw)
            if target_type is bool or type_name == "bool":
                return raw in ("1", "true", "True", "yes")
            if target_type is str or type_name == "str":
                return raw
            # 尝试 JSON 解析（list、dict、嵌套对象）
            return json.loads(raw)
        except (ValueError, json.JSONDecodeError):
            return raw
