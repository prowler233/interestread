"""用户凭据的服务端加密主密钥，不进入数据库或任务快照。"""
import os
from pathlib import Path
from pydantic import SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class CredentialSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=Path(__file__).resolve().parents[2] / ".env",
        env_prefix="USER_CREDENTIALS_", extra="ignore", hide_input_in_errors=True)
    encryption_key: SecretStr = SecretStr("")

    @model_validator(mode="after")
    def container_key(self):
        folder = os.environ.get("INTERESTREAD_SECRETS_DIR")
        if folder and not self.encryption_key.get_secret_value():
            self.encryption_key = SecretStr((Path(folder) / "credentials.key").read_text().strip())
        return self
