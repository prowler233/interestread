"""关键词筛选规则及平台查询拆分配置。"""

import re
from typing import Annotated
from uuid import UUID
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator, StringConstraints, model_serializer
from pydantic_settings import BaseSettings, SettingsConfigDict


ROOT = Path(__file__).resolve().parent


Label = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]


class Section(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: UUID
    title: Label
    keywords: list[Label] = Field(min_length=1, max_length=40)


class Topic(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: UUID
    title: Label
    sections: list[Section] = Field(min_length=1, max_length=30)


class KeywordSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    include: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)

    name: Label = "Workflow"
    topics: list[Topic] = Field(default_factory=list, max_length=30)
    @model_validator(mode="before")
    @classmethod
    def ignore_retired_threshold(cls, value):
        # 旧偏好和任务快照仍可读取；阈值不再参与筛选或向外返回。
        if isinstance(value, dict) and "threshold" in value:
            value = {key: item for key, item in value.items() if key != "threshold"}
        return value

    @field_validator("exclude")
    @classmethod
    def normalize_exclude(cls, value):
        # 兼容直接提交 API 的调用方：去首尾空白并去重，仍拒绝空关键词。
        cleaned = [word.strip() for word in value]
        if any(not word for word in cleaned):
            raise ValueError("排除关键词不能是空字符串")
        return list(dict.fromkeys(cleaned))

    @model_validator(mode="after")
    def unique_ids(self):
        nodes = [*self.topics, *(s for t in self.topics for s in t.sections)]
        if len(nodes) != len({v.id for v in nodes}):
            raise ValueError("主题和小标题 ID 不可重复")
        if sum(len(s.keywords) for t in self.topics for s in t.sections) > 500:
            raise ValueError("关键词总数不能超过 500")
        return self

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        data = handler(self)
        if not self.topics and self.name == "Workflow":
            for key in ("name", "topics"):
                data.pop(key, None)
        return data

    def groups(self):
        if self.topics:
            return {str(s.id): [(k,) for k in s.keywords] for t in self.topics for s in t.sections}
        groups = {}
        for rule in self.include:
            words, separator, category = rule.partition("->")
            category = category.strip() if separator else "未分类"
            clauses = [
                tuple(word.strip() for word in re.split(r"[&＆]", branch))
                for branch in re.split(r"[,，]", words)
            ]
            if not category or "->" in category or any(not word for clause in clauses for word in clause):
                raise ValueError("关键词格式应为 关键词1&关键词2, 关键词3 -> 类别，词与类别不能为空")
            groups.setdefault(category, []).extend(clauses)
        return {category: list(dict.fromkeys(clauses)) for category, clauses in groups.items()}


def topics_task_name(keyword):
    """任务名称复用既有 keyword.name 字段，取所选主题名称。"""
    titles = list(dict.fromkeys(topic.title for topic in keyword.topics if topic.title))
    return "、".join(titles)[:100] if titles else keyword.name


class FilterSystemSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ROOT.parent / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
        env_prefix="FILTER_",
        env_nested_delimiter="__",
    )
    search_max_terms: int = Field(default=4, ge=1, le=20)
    search_max_chars: int = Field(default=200, ge=32, le=512)
    title_weight: float = Field(default=2.0, gt=0, le=20)
    bm25_k1: float = Field(default=1.5, gt=0, le=10)
    bm25_b: float = Field(default=0.75, ge=0, le=1)
    bm25_min_score: float = Field(default=0.5, ge=0)
    simhash_max_distance: int = Field(default=3, ge=0, le=64)
    simhash_window_days: int = Field(default=30, ge=1, le=3650)
    simhash_recent_limit: int = Field(default=2000, ge=1, le=100000)
    embedding_model_path: str = str(ROOT.parent / ".state/bge-m3/model_quantized.onnx")
    embedding_tokenizer_path: str = str(ROOT.parent / ".state/bge-m3/tokenizer.json")
    embedding_model_version: str = "bge-m3-int8-v1"
    hybrid_threshold: float = Field(default=0.56, ge=-1, le=1)
    hybrid_dense_threshold: float = Field(default=0.8, gt=-1, le=1)
    hybrid_dense_weight: float = Field(default=0.6, gt=0, le=1)
    hybrid_sparse_weight: float = Field(default=0.4, gt=0, le=1)
    # 旧任务快照可能带有该字段；语义筛选改为全量混合评分后不再使用。
    hybrid_rescue_threshold: float = Field(default=0.63, ge=-1, le=1)
    embedding_onnx_threads: int = Field(default=2, ge=1, le=8)

    @classmethod
    def settings_customise_sources(
        cls, settings_cls, init_settings, env_settings, dotenv_settings, file_secret_settings
    ):
        return env_settings, dotenv_settings, init_settings, file_secret_settings

    @classmethod
    def load(cls, path: Path = ROOT / "filter.yaml"):
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            # 向量复排是自带的固定流程；兼容旧本地配置里曾用过的开关。
            data.pop("hybrid_enabled", None)
        if not isinstance(data, dict) or data.keys() - cls.model_fields.keys():
            raise ValueError("筛选 YAML 格式错误或包含未知字段")
        return cls(**data)


class FilterSettings(BaseModel):
    """单次 Workflow 的运行配置；关键词仅由用户、请求或历史快照提供。"""

    model_config = ConfigDict(extra="forbid")
    keyword: KeywordSettings = Field(default_factory=KeywordSettings)
    search_max_terms: int = Field(default=4, ge=1, le=20)
    search_max_chars: int = Field(default=200, ge=32, le=512)
    title_weight: float = Field(default=2.0, gt=0, le=20)
    bm25_k1: float = Field(default=1.5, gt=0, le=10)
    bm25_b: float = Field(default=0.75, ge=0, le=1)
    bm25_min_score: float = Field(default=0.5, ge=0)
    simhash_max_distance: int = Field(default=3, ge=0, le=64)
    simhash_window_days: int = Field(default=30, ge=1, le=3650)
    simhash_recent_limit: int = Field(default=2000, ge=1, le=100000)
    embedding_model_path: str = str(ROOT.parent / ".state/bge-m3/model_quantized.onnx")
    embedding_tokenizer_path: str = str(ROOT.parent / ".state/bge-m3/tokenizer.json")
    embedding_model_version: str = "bge-m3-int8-v1"
    hybrid_threshold: float = Field(default=0.56, ge=-1, le=1)
    hybrid_dense_threshold: float = Field(default=0.8, gt=-1, le=1)
    hybrid_dense_weight: float = Field(default=0.6, gt=0, le=1)
    hybrid_sparse_weight: float = Field(default=0.4, gt=0, le=1)
    # 旧任务快照可能带有该字段；语义筛选改为全量混合评分后不再使用。
    hybrid_rescue_threshold: float = Field(default=0.63, ge=-1, le=1)
    embedding_onnx_threads: int = Field(default=2, ge=1, le=8)

    @model_validator(mode="after")
    def validate_keywords(self):
        if any(not word.strip() for word in self.keyword.include + self.keyword.exclude):
            raise ValueError("关键词不能是空字符串")
        self.keyword.groups()
        return self
