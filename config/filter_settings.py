"""关键词筛选规则及平台查询拆分配置。"""
import re
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


ROOT = Path(__file__).resolve().parent


class KeywordSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    include: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)

    def groups(self):
        groups = {}
        for rule in self.include:
            words, separator, category = rule.partition("->")
            category = category.strip() if separator else "未分类"
            clauses = [tuple(word.strip() for word in re.split(r"[&＆]", branch))
                       for branch in re.split(r"[,，]", words)]
            if not category or "->" in category or any(not word for clause in clauses for word in clause):
                raise ValueError("关键词格式应为 关键词1&关键词2, 关键词3 -> 类别，词与类别不能为空")
            groups.setdefault(category, []).extend(clauses)
        return {category: list(dict.fromkeys(clauses)) for category, clauses in groups.items()}


class FilterSystemSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ROOT.parent / ".env", env_file_encoding="utf-8",
        extra="ignore", hide_input_in_errors=True, env_prefix="FILTER_",
        env_nested_delimiter="__",
    )
    search_max_terms: int = Field(default=4, ge=1, le=20)
    search_max_chars: int = Field(default=200, ge=32, le=512)

    @classmethod
    def settings_customise_sources(cls, settings_cls, init_settings, env_settings,
                                   dotenv_settings, file_secret_settings):
        return env_settings, dotenv_settings, init_settings, file_secret_settings

    @classmethod
    def load(cls, path: Path = ROOT / "filter.yaml"):
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or data.keys() - cls.model_fields.keys():
            raise ValueError("筛选 YAML 格式错误或包含未知字段")
        return cls(**data)


class FilterSettings(BaseModel):
    """单次 Workflow 的运行配置；关键词仅由用户、请求或历史快照提供。"""
    model_config = ConfigDict(extra="forbid")
    keyword: KeywordSettings = Field(default_factory=KeywordSettings)
    search_max_terms: int = Field(default=4, ge=1, le=20)
    search_max_chars: int = Field(default=200, ge=32, le=512)

    @model_validator(mode="after")
    def validate_keywords(self):
        if any(not word.strip() for word in self.keyword.include + self.keyword.exclude):
            raise ValueError("关键词不能是空字符串")
        self.keyword.groups()
        return self
