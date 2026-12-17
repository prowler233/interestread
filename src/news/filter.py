"""基础过滤、关键词/BM25 主题筛选及平台查询词生成；不调用模型。"""
from pathlib import Path
from typing import Literal
import unicodedata

from pydantic import BaseModel, Field

from config.filter_settings import FilterSettings, FilterSystemSettings, ROOT
from src.db.failures import ProcessingError
from src.news.parse import NewsItem
from src.news.preprocess import basic_filter_reason
from src.news.relevance import (
    BM25Corpus, BM25Document, keyword_coverage, tokenize,
)


class FilterOutcome(BaseModel):
    index: int
    status: Literal["kept", "excluded", "insufficient", "failed"]
    reason: str
    tags: list[str] = Field(default_factory=list)
    summary: str | None = None
    identity: str | None = None
    # 长关键词只差覆盖度、尚未进入 BM25 的候选可由本地向量语义召回。
    keyword_coverage_missed: bool = False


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


def _before_relevance(item: NewsItem, index: int, settings: FilterSettings) -> FilterOutcome | None:
    """基础过滤、URL 安全校验与显式排除词；这些规则不交给语义模型。"""
    from src.news.page_fetch import validate_public_url

    reason = basic_filter_reason(item)
    if reason:
        return FilterOutcome(index=index, status="excluded", reason=reason)
    try:
        validate_public_url(str(item.url))
    except ValueError:
        return FilterOutcome(index=index, status="excluded", reason="URL 安全校验未通过")
    exclude = tuple(filter(None, map(_compact, settings.keyword.exclude)))
    if exclude:
        compact = _compact(f"{item.title}\n{item.source_excerpt or ''}")
        if any(word in compact for word in exclude):
            return FilterOutcome(index=index, status="excluded", reason="命中排除关键词")
    return None


class BasicFilter:
    """只做基础过滤/排除词；主题相关度完全交给本地 BGE-M3 语义筛选。"""

    def __init__(self, settings: FilterSettings):
        self.settings = settings
        self.labels = {str(section.id): f"{topic.title} / {section.title}"
                       for topic in settings.keyword.topics for section in topic.sections}

    def outcome(self, item: NewsItem, index: int = 0) -> FilterOutcome:
        excluded = _before_relevance(item, index, self.settings)
        if excluded is not None:
            return excluded
        if not self.settings.keyword.groups():
            return FilterOutcome(index=index, status="kept", reason="未配置主题",
                                 tags=["未分类"])
        return FilterOutcome(index=index, status="kept", reason="待语义筛选")


class KeywordFilter:
    """单轮复用的关键词规则与近期 BM25 语料。"""

    def __init__(self, settings: FilterSettings, corpus: BM25Corpus | None = None):
        self.settings = settings
        self.corpus = corpus
        self.exclude = tuple(filter(None, map(_compact, settings.keyword.exclude)))
        groups = settings.keyword.groups()
        terms = {word: frozenset(tokenize(word))
                 for clauses in groups.values() for clause in clauses for word in clause}
        self.groups = {
            tag: [(tuple(terms[word] for word in clause),
                   tuple(dict.fromkeys(tokenize(" ".join(clause)))))
                  for clause in clauses]
            for tag, clauses in groups.items()
        }
        self.labels = {str(section.id): f"{topic.title} / {section.title}"
                       for topic in settings.keyword.topics for section in topic.sections}

    def _matching_tags(self, item: NewsItem) -> tuple[list[str], bool]:
        if not self.groups:
            return [], False
        provenance = [tag for tag in item.search_tags if tag in self.groups] if item.search_query else []
        title = tokenize(item.title)
        excerpt = tokenize(item.source_excerpt or "")
        words = set(title) | set(excerpt)
        coverage = {}
        for tag in provenance or self.groups:
            for requirements, _ in self.groups[tag]:
                for wanted in requirements:
                    if wanted not in coverage:
                        coverage[wanted] = keyword_coverage(wanted, words) > 0
        tags = []
        scores = {}
        coverage_passed = False
        document = None
        for tag in provenance or self.groups:
            for requirements, query in self.groups[tag]:
                if not all(coverage[wanted] for wanted in requirements):
                    continue
                coverage_passed = True
                if query not in scores:
                    if document is None:
                        settings = self.settings
                        document = BM25Document(title, excerpt, self.corpus,
                                                k1=settings.bm25_k1, b=settings.bm25_b,
                                                title_weight=settings.title_weight)
                    scores[query] = document.score(query)
                score = scores[query]
                if score > 0 and score >= self.settings.bm25_min_score:
                    tags.append(self.labels.get(tag, tag))
                    break
        return tags, coverage_passed

    def outcome(self, item: NewsItem, index: int = 0) -> FilterOutcome:
        excluded = _before_relevance(item, index, self.settings)
        if excluded is not None:
            return excluded
        tags, coverage_passed = self._matching_tags(item)
        keep = not self.groups or bool(tags)
        reason = ("符合关键词规则" if keep else
                  "搜索命中但标题和摘要未匹配关键词" if item.search_query else
                  "未满足包含关键词规则")
        return FilterOutcome(index=index, status="kept" if keep else "excluded", reason=reason,
                             tags=tags or (["未分类"] if keep else []),
                             keyword_coverage_missed=bool(self.groups and not keep and not coverage_passed))


def keyword_outcome(item: NewsItem, index: int, settings: FilterSettings, *,
                    corpus: BM25Corpus | None = None) -> FilterOutcome:
    return KeywordFilter(settings, corpus).outcome(item, index)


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


async def filter_items(items, settings, *, on_error=None, corpus: BM25Corpus | None = None, matcher=None):
    matcher = matcher or KeywordFilter(settings, corpus)
    outcomes = []
    for index, item in enumerate(items):
        try:
            outcomes.append(matcher.outcome(item, index))
        except Exception as exc:
            outcome = FilterOutcome(index=index, status="failed", reason="关键词筛选未完成")
            outcomes.append(outcome)
            if on_error:
                await on_error(ProcessingError(stage="filter", source_id=item.source,
                    item_positions=[index], error_type=type(exc).__name__, reason=outcome.reason))
    return outcomes
