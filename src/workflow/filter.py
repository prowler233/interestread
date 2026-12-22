"""基础过滤、多信号关键词相关性筛选及平台查询词生成；不调用模型。"""
from pathlib import Path
from typing import Literal
import unicodedata

from pydantic import BaseModel, Field

from config.filter_settings import FilterSettings, FilterSystemSettings, ROOT
from src.tasks.failures import ProcessingError
from src.news.models import NewsItem
from src.workflow.preprocess import basic_filter_reason
from src.workflow.keywords import compile_keyword, prepare_document, score_prepared


class FilterOutcome(BaseModel):
    index: int
    status: Literal["kept", "excluded", "insufficient", "failed"]
    reason: str
    tags: list[str] = Field(default_factory=list)
    summary: str | None = None
    identity: str | None = None


def load_filter_settings(path: Path = ROOT / "filter.yaml", *, overrides: dict | None = None) -> FilterSettings:
    # 系统文件仅提供查询拆分限制；个人关键词不再从 YAML 或环境变量读取。
    if overrides and overrides.keys() - {"keyword"}:
        raise ValueError("个人或请求只能覆盖关键词，不允许修改系统查询限制")
    return FilterSettings(**{**FilterSystemSettings.load(path).model_dump(), **(overrides or {})})


def _fold(text: str) -> str:
    return unicodedata.normalize("NFKC", text).casefold()


def _compact(text: str) -> str:
    """排除词比较用：忽略大小写、全半角、空白和标点。"""
    return "".join(ch for ch in _fold(text) if ch.isalnum())


def _before_relevance(item: NewsItem, index: int, exclude: tuple[str, ...]) -> FilterOutcome | None:
    """基础过滤、URL 安全校验与显式排除词；这些规则不交给语义模型。"""
    from src.sources.page_fetch import validate_public_url

    reason = basic_filter_reason(item)
    if reason:
        return FilterOutcome(index=index, status="excluded", reason=reason)
    try:
        validate_public_url(str(item.url))
    except ValueError:
        return FilterOutcome(index=index, status="excluded", reason="URL 安全校验未通过")
    if exclude:
        compact = _compact(f"{item.title}\n{item.source_excerpt or ''}")
        if any(word in compact for word in exclude):
            return FilterOutcome(index=index, status="excluded", reason="命中排除关键词")
    return None


class KeywordFilter:
    """多信号词法相关性筛选，不调用向量模型或 LLM。

    每条关键词规则计算覆盖率、字段权重、邻接度和完整短语四路信号：
    中文按重叠二元词元允许部分覆盖，英文整词必须命中；空白分隔的多个词
    全部达到门槛（AND）。通过覆盖率门槛且综合分达到阈值才收录。
    """

    def __init__(self, settings: FilterSettings):
        self.settings = settings
        self.min_coverage = settings.keyword_min_coverage
        self.min_score = settings.keyword_min_score
        self.exclude = tuple(filter(None, map(_compact, settings.keyword.exclude)))
        self.rules = {
            tag: tuple(compile_keyword(" ".join(clause)) for clause in clauses)
            for tag, clauses in settings.keyword.groups().items()
        }
        self.labels = {str(section.id): f"{topic.title} / {section.title}"
                       for topic in settings.keyword.topics for section in topic.sections}

    def _evaluate(self, item: NewsItem) -> tuple[list[str], bool]:
        if not self.rules:
            return [], False
        provenance = ([tag for tag in item.search_tags if tag in self.rules]
                      if item.search_query else [])
        document = prepare_document(item.title, item.source_excerpt or "")
        tags, passed_gate = [], False
        for tag in provenance or self.rules:
            matched = False
            for keyword in self.rules[tag]:
                result = score_prepared(
                    keyword, document,
                    min_coverage=self.min_coverage,
                )
                passed_gate = passed_gate or result.passed_gate
                if result.passed_gate and result.score >= self.min_score:
                    matched = True
                    break
            if matched:
                tags.append(self.labels.get(tag, tag))
        return list(dict.fromkeys(tags)), passed_gate

    def outcome(self, item: NewsItem, index: int = 0) -> FilterOutcome:
        excluded = _before_relevance(item, index, self.exclude)
        if excluded is not None:
            return excluded
        if not self.rules:
            return FilterOutcome(index=index, status="kept", reason="未配置主题",
                                 tags=["未分类"])
        tags, passed_gate = self._evaluate(item)
        if tags:
            return FilterOutcome(index=index, status="kept", reason="命中关键词规则", tags=tags)
        if passed_gate:
            return FilterOutcome(index=index, status="excluded", reason="关键词相关性不足")
        reason = "搜索命中但标题和摘要未命中关键词" if item.search_query else "未命中关键词"
        return FilterOutcome(index=index, status="excluded", reason=reason)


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


def search_query_tags(settings):
    """Keep category provenance when queries are split or shared by categories."""
    result = {}
    for tag, clauses in settings.keyword.groups().items():
        terms = ["(" + " ".join(clause) + ")" if len(clause) > 1 else clause[0] for clause in clauses]
        for query in split_terms([terms], settings.search_max_terms, settings.search_max_chars):
            result.setdefault(query, []).append(tag)
    return result


async def build_search_queries(crawl, settings, *, on_error=None):
    """按配置关键词生成平台查询，不调用模型；失败只影响需要查询词的来源。"""
    sources = [s for s in crawl.iter_sources() if s.enabled and s.adapter == "platforms"
               and s.needs_query and not (s.query or "").strip()]
    if not sources:
        return {}
    try:
        queries = list(search_query_tags(settings))
        if not queries:
            raise ValueError("搜索来源没有可用的关注词")
        return {s.id: queries for s in sources}
    except ValueError as exc:
        if on_error:
            for source in sources:
                await on_error(ProcessingError(stage="search", source_id=source.id,
                    error_type=type(exc).__name__, reason=str(exc)))
        return {s.id: [] for s in sources}


async def filter_items(items, settings, *, on_error=None, matcher=None):
    matcher = matcher or KeywordFilter(settings)
    outcomes = []
    for index, item in enumerate(items):
        try:
            outcomes.append(matcher.outcome(item, index))
        except Exception as exc:
            outcome = FilterOutcome(index=index, status="failed", reason="筛选未完成")
            outcomes.append(outcome)
            if on_error:
                await on_error(ProcessingError(stage="filter", source_id=item.source,
                    item_positions=[index], error_type=type(exc).__name__, reason=outcome.reason))
    return outcomes
