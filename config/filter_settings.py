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

# 已移除的历史筛选字段：旧任务快照和旧 filter.yaml 读取时忽略，不再参与筛选。
RETIRED_FILTER_FIELDS = frozenset({
    "simhash_max_distance", "simhash_window_days", "simhash_recent_limit",
    "title_weight", "bm25_k1", "bm25_b", "bm25_min_score", "hybrid_rescue_threshold",
    # 已移除的 Workflow 向量筛选配置；旧 filter.yaml / 旧任务快照读取时忽略。
    "filter_mode", "embedding_model_path", "embedding_tokenizer_path",
    "embedding_model_version", "embedding_max_tokens", "embedding_onnx_threads",
    "hybrid_threshold", "hybrid_dense_threshold", "hybrid_dense_weight", "hybrid_sparse_weight",
})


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
    # 词法相关性引擎：中文二元词元覆盖率门槛，以及综合字段/邻接/短语后的最低得分。
    keyword_min_coverage: float = Field(default=0.6, gt=0, le=1)
    keyword_min_score: float = Field(default=0.72, gt=0, le=1)

    @classmethod
    def settings_customise_sources(
        cls, settings_cls, init_settings, env_settings, dotenv_settings, file_secret_settings
    ):
        return env_settings, dotenv_settings, init_settings, file_secret_settings

    @classmethod
    def load(cls, path: Path = ROOT / "filter.yaml"):
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            # 兼容旧 filter.yaml 中已退役的向量筛选和关键词参数。
            for key in ("hybrid_enabled", *RETIRED_FILTER_FIELDS):
                data.pop(key, None)
        if not isinstance(data, dict) or data.keys() - cls.model_fields.keys():
            raise ValueError("筛选 YAML 格式错误或包含未知字段")
        return cls(**data)


class FilterSettings(BaseModel):
    """单次 Workflow 的运行配置；关键词仅由用户、请求或历史快照提供。"""

    model_config = ConfigDict(extra="forbid")
    keyword: KeywordSettings = Field(default_factory=KeywordSettings)
    search_max_terms: int = Field(default=4, ge=1, le=20)
    search_max_chars: int = Field(default=200, ge=32, le=512)
    keyword_min_coverage: float = Field(default=0.6, gt=0, le=1)
    keyword_min_score: float = Field(default=0.72, gt=0, le=1)

    @model_validator(mode="after")
    def validate_keywords(self):
        if any(not word.strip() for word in self.keyword.include + self.keyword.exclude):
            raise ValueError("关键词不能是空字符串")
        self.keyword.groups()
        return self
