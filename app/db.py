import logging

from psycopg_pool import ConnectionPool

from app.config import get_settings

logger = logging.getLogger("backup_api")

_pool: ConnectionPool | None = None


def get_pool() -> ConnectionPool:
    if _pool is None:
        raise RuntimeError("连接池尚未初始化")
    return _pool


def init_pool() -> ConnectionPool:
    global _pool
    settings = get_settings()
    _pool = ConnectionPool(
        conninfo=settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        open=True,
        kwargs={"autocommit": True},
    )
    logger.info("数据库连接池已初始化 min=%s max=%s",
                settings.db_pool_min, settings.db_pool_max)
    return _pool


def close_pool() -> None:
    global _pool
    if _pool is not None:
        _pool.close()
        _pool = None
        logger.info("数据库连接池已关闭")
