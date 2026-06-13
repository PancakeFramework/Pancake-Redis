"""Redis 连接工厂 — 管理连接池

配置项（YAML）：
  pancake.redis.url:                    redis://localhost:6379
  pancake.redis.db:                     0
  pancake.redis.password:               null
  pancake.redis.pool.max_connections:   10
  pancake.redis.pool.socket_timeout:    5
  pancake.redis.pool.socket_connect_timeout: 5
  pancake.redis.pool.retry_on_timeout:  true
"""

import logging

logger = logging.getLogger(__name__)


class RedisConnectionFactory:
    """Redis 连接工厂 — 基于 redis.asyncio.ConnectionPool

    使用方法:
        factory = RedisConnectionFactory(url="redis://localhost:6379")
        conn = await factory.get_connection()
        await conn.ping()
        await factory.close()
    """

    def __init__(
        self,
        url: str = "redis://localhost:6379",
        db: int = 0,
        password: str = None,
        max_connections: int = 10,
        socket_timeout: float = 5.0,
        socket_connect_timeout: float = 5.0,
        retry_on_timeout: bool = True,
        decode_responses: bool = True,
    ):
        self.url = url
        self.db = db
        self.password = password
        self.max_connections = max_connections
        self.socket_timeout = socket_timeout
        self.socket_connect_timeout = socket_connect_timeout
        self.retry_on_timeout = retry_on_timeout
        self.decode_responses = decode_responses
        self._pool = None
        self._conn = None

    async def get_connection(self):
        """获取 Redis 连接（共享单连接，通过连接池管理）"""
        if self._conn is None:
            import redis.asyncio as aioredis

            self._pool = aioredis.ConnectionPool.from_url(
                self.url,
                db=self.db,
                password=self.password,
                max_connections=self.max_connections,
                socket_timeout=self.socket_timeout,
                socket_connect_timeout=self.socket_connect_timeout,
                retry_on_timeout=self.retry_on_timeout,
                decode_responses=self.decode_responses,
            )
            self._conn = aioredis.Redis(connection_pool=self._pool)
            logger.info(
                f"Redis 连接池已创建: {self.url} (db={self.db}, "
                f"max_connections={self.max_connections})"
            )
        return self._conn

    async def close(self):
        """关闭连接池"""
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
        if self._pool is not None:
            await self._pool.disconnect()
            self._pool = None
            logger.info("Redis 连接池已关闭")

    async def ping(self) -> bool:
        """检测连接是否可用"""
        try:
            conn = await self.get_connection()
            return await conn.ping()
        except Exception as e:
            logger.warning(f"Redis ping 失败: {e}")
            return False

    @property
    def is_connected(self) -> bool:
        return self._conn is not None

    @classmethod
    def from_settings(cls, settings_get) -> "RedisConnectionFactory":
        """从 Pancake 配置创建工厂实例

        Args:
            settings_get: settings.get 函数
        """
        return cls(
            url=settings_get("pancake.redis.url", "redis://localhost:6379"),
            db=int(settings_get("pancake.redis.db", 0)),
            password=settings_get("pancake.redis.password"),
            max_connections=int(settings_get("pancake.redis.pool.max_connections", 10)),
            socket_timeout=float(settings_get("pancake.redis.pool.socket_timeout", 5.0)),
            socket_connect_timeout=float(settings_get("pancake.redis.pool.socket_connect_timeout", 5.0)),
            retry_on_timeout=bool(settings_get("pancake.redis.pool.retry_on_timeout", True)),
        )
