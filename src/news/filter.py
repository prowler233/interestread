"""关键词筛选及平台查询词生成；AI 调查统一由 AgentLoop 负责。"""
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field

from config.filter_settings import FilterSettings, ROOT
from src.db.failures import ProcessingError
from src.news.parse import NewsItem


class FilterOutcome(BaseModel):
    index: int
    status: Literal["kept", "excluded", "insufficient", "failed"]
    reason: str
    tags: list[str] = Field(default_factory=list)
    summary: str | None = None
    identity: str | None = None


def load_filter_settings(path: Path = ROOT / "filter.yaml", *, overrides: dict | None = None) -> FilterSettings:
    # YAML 只保存关键词规则；请求允许覆盖的字段优先于环境配置。
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.keys() - FilterSettings.model_fields.keys():
        raise ValueError("筛选 YAML 格式错误或包含未知字段")
    if not overrides:
        return FilterSettings(**data)
    class RequestSettings(FilterSettings):
        @classmethod
        def settings_customise_sources(cls, settings_cls, init_settings, env_settings,
                                       dotenv_settings, file_secret_settings):
            return lambda: overrides, env_settings, dotenv_settings, init_settings, file_secret_settings
    return RequestSettings(**data)

def keyword_outcome(item: NewsItem, index: int, settings: FilterSettings) -> FilterOutcome:
    text = "\n".join((item.title, item.source_excerpt, item.content)).casefold()
    rules = settings.keyword
    if any(word.casefold() in text for word in rules.exclude):
        return FilterOutcome(index=index, status="excluded", reason="命中排除关键词")
    groups = rules.groups()
    matches = {tag: [all(word.casefold() in text for word in clause) for clause in clauses]
               for tag, clauses in groups.items()}
    # 每个类别内命中任一条件即可归类；& 组合仍要求全部词命中。
    tags = [tag for tag, values in matches.items() if any(values)]
    keep = not groups or bool(tags)
    return FilterOutcome(index=index, status="kept" if keep else "excluded",
                         reason="符合关键词规则" if keep else "未满足包含关键词规则",
                         tags=tags or (["未分类"] if keep else []))

def split_terms(groups: list[list[str]], max_terms: int, max_chars: int) -> list[str]:
    queries = []
    for terms in groups:
        chunk = []
        for term in dict.fromkeys(terms):
            if len(term) > max_chars:
                raise ValueError("单个搜索条件超过 search_max_chars，不能无损拆分")
            candidate = " OR ".join([*chunk, term])
            if chunk and (len(chunk) >= max_terms or len(candidate) > max_chars):
                queries.append(" OR ".join(chunk))
                chunk = []
            chunk.append(term)
        if chunk:
            queries.append(" OR ".join(chunk))
    return list(dict.fromkeys(queries))

async def build_search_queries(crawl, settings, *, on_error=None):
    """按配置关键词生成平台查询，不调用模型；失败只影响需要查询词的来源。"""
    sources = [s for s in crawl.iter_sources() if s.enabled and s.adapter == "platforms"
               and s.needs_query and not (s.query or "").strip()]
    if not sources:
        return {}
    try:
        groups = settings.keyword.groups()
        terms = [["(" + " ".join(clause) + ")" if len(clause) > 1 else clause[0]
                  for clause in clauses] for clauses in groups.values()]
        queries = split_terms(terms, settings.search_max_terms, settings.search_max_chars)
        if not queries:
            raise ValueError("搜索来源没有可用的关注词")
        return {s.id: queries for s in sources}
    except ValueError as exc:
        if on_error:
            for source in sources:
                await on_error(ProcessingError(stage="search", source_id=source.id,
                    error_type=type(exc).__name__, reason=str(exc)))
        return {s.id: [] for s in sources}


async def filter_items(items, settings, *, on_error=None):
    outcomes = []
    for index, item in enumerate(items):
        try:
            outcomes.append(keyword_outcome(item, index, settings))
        except Exception as exc:
            outcome = FilterOutcome(index=index, status="failed", reason="关键词筛选未完成")
            outcomes.append(outcome)
            if on_error:
                await on_error(ProcessingError(stage="filter", source_id=item.source,
                    item_positions=[index], error_type=type(exc).__name__, reason=outcome.reason))
    return outcomes
