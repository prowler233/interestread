"""数据库连接配置；支持 Compose 管理的持久密钥。"""

import os
from pathlib import Path

from pydantic import Field, MySQLDsn, SecretStr, TypeAdapter, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL, make_url


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[2] / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
        populate_by_name=True,
    )

    database_url: SecretStr = Field(validation_alias="DATABASE_URL")

    @classmethod
    def settings_customise_sources(cls, settings_cls, init_settings, env_settings, dotenv_settings, file_secret_settings):
        def managed_database():
            if os.environ.get("INTERESTREAD_CONTAINER_DATABASE") != "true":
                return {}
            from src.runtime.container import environment
            configured = environment(os.environ.get("INTERESTREAD_SECRETS_DIR", "/data/secrets"), os.environ)
            return {"DATABASE_URL": configured["DATABASE_URL"]}
        return init_settings, managed_database, env_settings, dotenv_settings, file_secret_settings

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        try:
            TypeAdapter(MySQLDsn).validate_python(value.get_secret_value())
        except ValueError:
            raise ValueError("DATABASE_URL 格式无效") from None
        return value

    def sqlalchemy_url(self) -> URL:
        return make_url(self.database_url.get_secret_value()).set(drivername="mysql+pymysql").update_query_dict({
            "charset": "utf8mb4", "init_command": "SET time_zone = '+00:00'"})


