"""资讯归档与过期清理设置。"""
from pathlib import Path
from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_FILE = Path(__file__).resolve().parents[2] / ".env"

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


