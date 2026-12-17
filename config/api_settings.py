"""HTTP 访问控制与后台投递设置；不改写现有 YAML。"""
from pathlib import Path
from pydantic import Field, RedisDsn, SecretStr, TypeAdapter, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_FILE = Path(__file__).resolve().parents[1] / ".env"

class APISettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ENV_FILE, env_prefix="API_", extra="ignore", hide_input_in_errors=True)
    auth_enabled: bool = False
    public_mode: bool = False
    active_runs: int = Field(default=3, ge=1)
    daily_runs: int = Field(default=50, ge=1)
    requests_per_minute: int = Field(default=120, ge=1)
    login_per_minute: int = Field(default=10, ge=1)
    registrations_per_hour: int = Field(default=5, ge=1)
    key: SecretStr = SecretStr("")
    registration_enabled: bool = False
    session_ttl_seconds: int = Field(default=86400, ge=300, le=2592000)

    @model_validator(mode="after")
    def require_key(self):
        if self.auth_enabled and not self.public_mode and not self.key.get_secret_value().strip():
            raise ValueError("启用 API 认证时必须设置 API_KEY")
        return self

class RetentionSettings(BaseSettings):
    """归档、过期均以最近一次观察为起点，按天计算。"""
    model_config = SettingsConfigDict(env_file=ENV_FILE, env_prefix="NEWS_", extra="ignore")
    archive_days: int = Field(default=30, ge=1, le=36500)
    expire_days: int = Field(default=90, ge=2, le=36500)
    cleanup_enabled: bool = True

    @model_validator(mode="after")
    def order(self):
        if self.expire_days <= self.archive_days:
            raise ValueError("过期天数必须大于归档天数")
        return self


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
    # 默认不启用任务队列固定水位；Workflow 的管道在途量由每次任务的目标动态计算。
    # 仅旧配置显式保留两者时仍启用队列背压。
    queue_high_watermark: int | None = Field(default=None, ge=1)
    queue_low_watermark: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def valid_dispatch_policy(self):
        if self.redispatch_max_seconds < self.redispatch_seconds:
            raise ValueError("最大退避间隔不能小于初始重投间隔")
        if ((self.queue_high_watermark is None) != (self.queue_low_watermark is None)):
            raise ValueError("队列高低水位必须同时配置或同时留空")
        if (self.queue_high_watermark is not None
                and self.queue_low_watermark >= self.queue_high_watermark):
            raise ValueError("背压恢复阈值必须小于暂停阈值")
        return self

    @field_validator("redis_url")
    @classmethod
    def valid_redis(cls, value):
        try:
            TypeAdapter(RedisDsn).validate_python(value.get_secret_value())
        except ValueError:
            raise ValueError("REDIS_URL 格式无效") from None
        return value
