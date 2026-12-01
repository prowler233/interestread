"""创建任务时的默认执行方式；请求覆盖不改写配置文件。"""
from pathlib import Path
from typing import Literal

import yaml
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parent
ExecutionMode = Literal["workflow", "agent"]


class TaskSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ROOT.parent / ".env", env_prefix="TASK_",
        extra="ignore", hide_input_in_errors=True)
    default_task_type: ExecutionMode = "agent"

    @classmethod
    def settings_customise_sources(cls, settings_cls, init_settings, env_settings,
                                   dotenv_settings, file_secret_settings):
        return env_settings, dotenv_settings, init_settings, file_secret_settings

    @classmethod
    def load(cls, path: Path = ROOT / "task.yaml"):
        values = yaml.safe_load(path.read_text(encoding="utf-8")) if path.is_file() else {}
        if not isinstance(values, dict) or values.keys() - cls.model_fields.keys():
            raise ValueError("task.yaml 格式无效或包含未知字段")
        return cls(**values)
