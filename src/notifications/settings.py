"""邮件通道配置，独立于数据库与任务队列。"""

from pathlib import Path

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class MailSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=Path(__file__).resolve().parents[2] / ".env",
        extra="ignore", hide_input_in_errors=True)

    smtp_enabled: bool = False
    smtp_host: str = "smtp.qq.com"
    smtp_port: int = Field(default=465, ge=1, le=65535)
    smtp_username: str = ""
    smtp_password: SecretStr = SecretStr("")  # QQ 邮箱授权码。
    smtp_from_email: str = ""
    smtp_timeout: int = Field(default=10, ge=1, le=120)

    @model_validator(mode="after")
    def validate_smtp_settings(self):
        if self.smtp_enabled:
            if not all(
                (
                    self.smtp_host,
                    self.smtp_username,
                    self.smtp_password.get_secret_value(),
                    self.smtp_from_email,
                )
            ):
                raise ValueError("启用 SMTP 前必须填写服务器、账号、授权码和发件邮箱")
        return self
