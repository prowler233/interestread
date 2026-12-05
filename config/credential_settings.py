"""用户凭据的服务端加密主密钥，不进入数据库或任务快照。"""
from pathlib import Path
from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class CredentialSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=Path(__file__).resolve().parents[1] / ".env",
        env_prefix="USER_CREDENTIALS_", extra="ignore", hide_input_in_errors=True)
    encryption_key: SecretStr = SecretStr("")
