"""既有规则事件的身份和证据模型；AI 调查使用 AgentLoop。"""
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Identity(Strict):
    subject: str = Field(min_length=2, max_length=200)
    action: str = Field(min_length=2, max_length=300)
    anchors: list[str] = Field(min_length=2, max_length=12)
    excluded_anchors: list[str] = Field(default_factory=list, max_length=12)
    description: str = Field(min_length=5, max_length=2000)

    @field_validator("anchors", "excluded_anchors")
    @classmethod
    def valid_anchors(cls, values):
        if any(len(a.strip()) < 2 or len(a) > 100 for a in values):
            raise ValueError("Anchors must be specific phrases of 2-100 characters")
        return list(dict.fromkeys(a.strip() for a in values))


class Claim(Strict):
    key: str = Field(min_length=2, max_length=120)
    summary: str = Field(min_length=2, max_length=600)
    quote: str = Field(min_length=2, max_length=1200)


class Decision(Strict):
    related: bool
    relation: Literal["original", "development", "discussion", "reference", "unrelated"]
    reason: str = Field(min_length=2, max_length=1000)
    facts: list[Claim] = Field(default_factory=list, max_length=12)
    themes: list[Claim] = Field(default_factory=list, max_length=12)



