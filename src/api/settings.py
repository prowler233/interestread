"""HTTP 访问控制、注册与会话设置。"""
from pathlib import Path
from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_FILE = Path(__file__).resolve().parents[2] / ".env"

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

