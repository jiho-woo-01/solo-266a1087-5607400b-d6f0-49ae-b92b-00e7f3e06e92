from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = Field(
        default="postgresql://backup:backup@localhost:5432/plant",
        alias="DATABASE_URL",
    )
    db_pool_min: int = Field(default=1, alias="DB_POOL_MIN")
    db_pool_max: int = Field(default=5, alias="DB_POOL_MAX")
    # 冻结请求等待在途同批写入结束的最长时间（毫秒）
    freeze_lock_timeout_ms: int = Field(
        default=30000, alias="FREEZE_LOCK_TIMEOUT_MS"
    )
    # 守护连接断线后的自愈巡检间隔（秒）
    freeze_watchdog_interval_s: float = Field(
        default=10.0, alias="FREEZE_WATCHDOG_INTERVAL_S"
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
