"""序列化器 — 值的序列化与反序列化

提供多种序列化策略，对标 Spring Data Redis 的 Serializer 体系：
  - StringSerializer:   str ↔ bytes
  - JsonSerializer:     Any ↔ JSON bytes（默认）
  - BytesSerializer:    bytes passthrough
  - StructSerializer:   dataclass/Struct ↔ JSON bytes（含类型信息）
  - PickleSerializer:   Python pickle（兜底）
"""

import json
import logging
import pickle
from abc import ABC, abstractmethod
from dataclasses import fields, is_dataclass
from typing import Any

logger = logging.getLogger(__name__)


class Serializer(ABC):
    """序列化器基类"""

    @abstractmethod
    def serialize(self, value: Any) -> bytes:
        """序列化: Python 对象 → bytes"""
        ...

    @abstractmethod
    def deserialize(self, data: bytes) -> Any:
        """反序列化: bytes → Python 对象"""
        ...


class StringSerializer(Serializer):
    """字符串序列化器 — str ↔ bytes"""

    def __init__(self, encoding: str = "utf-8"):
        self.encoding = encoding

    def serialize(self, value: Any) -> bytes:
        if isinstance(value, bytes):
            return value
        return str(value).encode(self.encoding)

    def deserialize(self, data: bytes) -> Any:
        if data is None:
            return None
        if isinstance(data, bytes):
            return data.decode(self.encoding)
        return str(data)


class JsonSerializer(Serializer):
    """JSON 序列化器 — Any ↔ JSON bytes

    默认序列化器，支持 dict、list、基本类型。
    不支持 dataclass 自动转换，需要配合 StructSerializer。
    """

    def __init__(self, encoding: str = "utf-8", ensure_ascii: bool = False):
        self.encoding = encoding
        self.ensure_ascii = ensure_ascii

    def serialize(self, value: Any) -> bytes:
        if value is None:
            return b""
        return json.dumps(value, ensure_ascii=self.ensure_ascii, default=str).encode(self.encoding)

    def deserialize(self, data: bytes) -> Any:
        if data is None or data == b"":
            return None
        if isinstance(data, bytes):
            data = data.decode(self.encoding)
        return json.loads(data)


class BytesSerializer(Serializer):
    """字节序列化器 — bytes passthrough"""

    def serialize(self, value: Any) -> bytes:
        if isinstance(value, bytes):
            return value
        if isinstance(value, str):
            return value.encode("utf-8")
        return bytes(value)

    def deserialize(self, data: bytes) -> Any:
        return data


class StructSerializer(Serializer):
    """Struct/dataclass 序列化器

    序列化时写入 __type__ 字段，反序列化时自动还原为正确的类。
    嵌套对象递归处理。

    用法:
        serializer = StructSerializer()
        data = serializer.serialize(User(id=1, name="Alice"))
        user = serializer.deserialize(data)  # 自动还原为 User 实例
    """

    def __init__(self, encoding: str = "utf-8"):
        self.encoding = encoding
        self._type_registry: dict[str, type] = {}

    def register_type(self, cls: type):
        """注册类型，用于反序列化时自动还原"""
        self._type_registry[cls.__name__] = cls
        # 同时注册模块全路径
        module = cls.__module__ or ""
        full_name = f"{module}.{cls.__name__}" if module else cls.__name__
        self._type_registry[full_name] = cls

    def _struct_to_dict(self, obj: Any) -> Any:
        """递归将 dataclass 转为 dict"""
        if is_dataclass(obj) and not isinstance(obj, type):
            result = {"__type__": type(obj).__name__}
            module = type(obj).__module__ or ""
            if module:
                result["__module__"] = module
            for f in fields(obj):
                val = getattr(obj, f.name)
                result[f.name] = self._struct_to_dict(val)
            return result
        elif isinstance(obj, list):
            return [self._struct_to_dict(item) for item in obj]
        elif isinstance(obj, dict):
            return {k: self._struct_to_dict(v) for k, v in obj.items()}
        return obj

    def _dict_to_struct(self, data: Any) -> Any:
        """递归将 dict 还原为 dataclass"""
        if isinstance(data, dict) and "__type__" in data:
            type_name = data["__type__"]
            module_name = data.get("__module__", "")

            cls = self._type_registry.get(type_name)
            if cls is None and module_name:
                full_name = f"{module_name}.{type_name}"
                cls = self._type_registry.get(full_name)

            if cls is None:
                # 尝试动态导入
                if module_name:
                    try:
                        import importlib
                        mod = importlib.import_module(module_name)
                        cls = getattr(mod, type_name, None)
                    except (ImportError, AttributeError):
                        pass

            if cls is None:
                logger.warning(f"未知类型: {type_name}，返回原始 dict")
                return {k: self._dict_to_struct(v) for k, v in data.items() if k not in ("__type__", "__module__")}

            # 还原字段
            kwargs = {}
            for f in fields(cls):
                if f.name in data:
                    kwargs[f.name] = self._dict_to_struct(data[f.name])
            return cls(**kwargs)
        elif isinstance(data, list):
            return [self._dict_to_struct(item) for item in data]
        elif isinstance(data, dict):
            return {k: self._dict_to_struct(v) for k, v in data.items()}
        return data

    def serialize(self, value: Any) -> bytes:
        if value is None:
            return b""
        converted = self._struct_to_dict(value)
        return json.dumps(converted, ensure_ascii=False, default=str).encode(self.encoding)

    def deserialize(self, data: bytes) -> Any:
        if data is None or data == b"":
            return None
        if isinstance(data, bytes):
            data = data.decode(self.encoding)
        parsed = json.loads(data)
        return self._dict_to_struct(parsed)


class PickleSerializer(Serializer):
    """Pickle 序列化器 — 兜底方案

    支持任意 Python 对象，但不安全，仅用于受信任环境。
    """

    def serialize(self, value: Any) -> bytes:
        if value is None:
            return b""
        return pickle.dumps(value)

    def deserialize(self, data: bytes) -> Any:
        if data is None or data == b"":
            return None
        return pickle.loads(data)


def get_serializer(name: str, **kwargs) -> Serializer:
    """根据名称获取序列化器实例

    Args:
        name: 序列化器名称 (json | string | bytes | struct | pickle)
    """
    serializers = {
        "json": JsonSerializer,
        "string": StringSerializer,
        "bytes": BytesSerializer,
        "struct": StructSerializer,
        "pickle": PickleSerializer,
    }
    cls = serializers.get(name)
    if cls is None:
        raise ValueError(f"未知序列化器: {name}，可选: {list(serializers.keys())}")
    return cls(**kwargs)
