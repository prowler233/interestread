"""Celery 队列、可靠投递与速率限制设置。"""
from pathlib import Path
from pydantic import Field, RedisDsn, SecretStr, TypeAdapter, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_FILE = Path(__file__).resolve().parents[2] / ".env"

class QueueSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ENV_FILE, env_prefix="TASK_", extra="ignore", hide_input_in_errors=True)
    redis_url: SecretStr = Field(validation_alias="REDIS_URL")
    queue_name: str = Field(default="interetread", min_length=1, max_length=100, pattern=r"^[A-Za-z0-9_-]+$")
    # 初期三个 Celery 执行进程；每个进程内部用 asyncio 处理 I/O 并发。
    worker_concurrency: int = Field(default=3, ge=1, le=64)
    poll_interval: float = Field(default=2, ge=0.1, le=60)
    redispatch_seconds: int = Field(default=30, ge=5, le=300)
    redispatch_max_seconds: int = Field(default=600, ge=5, le=86400)
    max_dispatch_attempts: int = Field(default=10, ge=1, le=10000)
    pending_timeout_seconds: int = Field(default=3600, ge=1, le=604800)
    reconcile_interval: float = Field(default=10, ge=0.1, le=300)
    reconcile_batch_size: int = Field(default=100, ge=1, le=10000)
    dispatch_rate_per_second: float = Field(default=5, gt=0, le=10000)

    @model_validator(mode="after")
    def valid_dispatch_policy(self):
        if self.redispatch_max_seconds < self.redispatch_seconds:
            raise ValueError("最大退避间隔不能小于初始重投间隔")
        return self

    @field_validator("redis_url")
    @classmethod
    def valid_redis(cls, value):
        try:
            TypeAdapter(RedisDsn).validate_python(value.get_secret_value())
        except ValueError:
            raise ValueError("REDIS_URL 格式无效") from None
        return value
