"""Workflow 的多信号关键词相关性引擎；纯本地词法计算，不调用模型。

匹配分四路信号：中文二元词元 / 英文整词的覆盖率、标题相对摘要的字段权重、
词元在文本中的连续邻接度、完整短语命中奖励。英文及数字词必须整词命中。
"""
from dataclasses import dataclass
from collections import Counter
from collections.abc import Sequence
import re
import unicodedata


_CJK_SPLIT_RE = re.compile(r"([\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af]+)")
_WORD_RE = re.compile(r"[a-z0-9]+")
_SPACE_RE = re.compile(r"\s+")

# 四路信号权重；标题命中的字段权重高于来源摘要。
_COVERAGE_WEIGHT = 0.45
_FIELD_WEIGHT = 0.30
_PROXIMITY_WEIGHT = 0.20
_PHRASE_WEIGHT = 0.05
_TITLE_FIELD_SCORE = 1.0
_EXCERPT_FIELD_SCORE = 0.8
DEFAULT_MIN_COVERAGE = 0.6
DEFAULT_MIN_SCORE = 0.72


def _fold(text: str) -> str:
    return unicodedata.normalize("NFKC", text or "").casefold()


def compact_text(text: str) -> str:
    """忽略大小写、全半角和空白；标点仍保留在原文中。"""
    return _SPACE_RE.sub("", _fold(text))


def tokenize(text: str) -> list[str]:
    """中文等连续文字切重叠二元词元，其他文字按字母数字整词切分。"""
    tokens: list[str] = []
    for run in _CJK_SPLIT_RE.split(_fold(text)):
        if not run:
            continue
        if _CJK_SPLIT_RE.fullmatch(run):
            tokens.extend([run] if len(run) == 1 else
                          [run[i:i + 2] for i in range(len(run) - 1)])
        else:
            tokens.extend(_WORD_RE.findall(run))
    return tokens


@dataclass(frozen=True)
class KeywordScore:
    score: float = 0.0
    coverage: float = 0.0
    field: float = 0.0
    proximity: float = 0.0
    phrase: bool = False
    passed_gate: bool = False


def _longest_adjacent_run(index: dict[str, int], tokens: Sequence[str]) -> int:
    """文本中按关键词词元顺序连续出现的最大长度，用于衡量短语邻近度。"""
    best = current = 0
    previous = -2
    for token in tokens:
        position = index.get(token)
        if position is None:
            current = 0
            previous = -2
            continue
        current = current + 1 if position == previous + 1 else 1
        previous = position
        best = max(best, current)
    return best


def _min_covering_window(wanted: frozenset[str], tokens: Sequence[str]) -> int | None:
    """包含全部查询词元的最短连续窗口（以词元数计）。"""
    counts: Counter[str] = Counter()
    have = 0
    left = 0
    best = None
    for right, token in enumerate(tokens):
        if token not in wanted:
            continue
        counts[token] += 1
        if counts[token] == 1:
            have += 1
        while have == len(wanted):
            span = right - left + 1
            best = span if best is None else min(best, span)
            left_token = tokens[left]
            left += 1
            if left_token in wanted:
                counts[left_token] -= 1
                if counts[left_token] == 0:
                    have -= 1
    return best


@dataclass(frozen=True, slots=True)
class KeywordQuery:
    parts: tuple[tuple[str, ...], ...]
    tokens: tuple[str, ...]
    wanted: frozenset[str]
    ascii_tokens: frozenset[str]
    index: dict[str, int]
    phrase: str
    multiword: bool


@dataclass(frozen=True, slots=True)
class KeywordDocument:
    title_tokens: tuple[str, ...]
    excerpt_tokens: tuple[str, ...]
    title_set: frozenset[str]
    excerpt_set: frozenset[str]
    tokens: frozenset[str]
    title: str
    excerpt: str


def compile_keyword(keyword: str) -> KeywordQuery:
    """每个任务的规则只编译一次，保留多词 AND 和英文整词语义。"""
    parts = [part for part in _fold(keyword).split() if part]
    groups = tuple(group for part in parts
                   if (group := tuple(dict.fromkeys(tokenize(part)))))
    tokens = tuple(dict.fromkeys(token for group in groups for token in group))
    return KeywordQuery(groups, tokens, frozenset(tokens),
                        frozenset(token for token in tokens if token.isascii()),
                        {token: position for position, token in enumerate(tokens)},
                        compact_text(keyword), len(parts) > 1)


def prepare_document(title: str, excerpt: str = "") -> KeywordDocument:
    """一条资讯只分词、规范化一次，供所有小标题和关键词共用。"""
    title_tokens, excerpt_tokens = tuple(tokenize(title)), tuple(tokenize(excerpt or ""))
    title_set, excerpt_set = frozenset(title_tokens), frozenset(excerpt_tokens)
    return KeywordDocument(title_tokens, excerpt_tokens, title_set, excerpt_set,
                           title_set | excerpt_set, compact_text(title), compact_text(excerpt or ""))


def score_prepared(query: KeywordQuery, document: KeywordDocument, *,
                   min_coverage: float = DEFAULT_MIN_COVERAGE) -> KeywordScore:
    """复用预处理结果；评分公式、覆盖率门槛与邻近窗口保持一致。"""
    query_order = query.tokens
    if not query_order:
        return KeywordScore()
    coverage_parts = [(sum(token in document.tokens for token in wanted), len(wanted))
                      for wanted in query.parts]
    total = sum(length for _, length in coverage_parts)
    matched = sum(hits for hits, _ in coverage_parts)
    coverage = matched / total if total else 0.0
    gate_parts = [(hits / length) >= min_coverage for hits, length in coverage_parts]
    passed_gate = query.ascii_tokens <= document.tokens and all(gate_parts)
    if not passed_gate:
        return KeywordScore(coverage=coverage, passed_gate=False)
    if query.multiword:
        # 空格分隔的多词关键词必须是邻近共现：所有词元要落在同一个小窗口内，
        # 防止长文里把「Steam」「独立游戏」「更新」等词东拼西凑成假命中。
        window_limit = max(24, 8 * len(query_order))
        windows = [span for span in (
            _min_covering_window(query.wanted, document.title_tokens),
            _min_covering_window(query.wanted, document.excerpt_tokens),
        ) if span is not None]
        if not windows or min(windows) > window_limit:
            return KeywordScore(coverage=coverage, passed_gate=False)

    # 字段权重：词元在标题中出现记 1.0，只在摘要中出现记 0.8。
    field = sum(
        _TITLE_FIELD_SCORE if token in document.title_set else
        _EXCERPT_FIELD_SCORE if token in document.excerpt_set else 0.0
        for token in query_order
    ) / len(query_order)
    best_run = max(_longest_adjacent_run(query.index, document.title_tokens),
                   _longest_adjacent_run(query.index, document.excerpt_tokens))
    proximity = min(1.0, best_run / len(query_order))
    phrase = bool(query.phrase) and (query.phrase in document.title or query.phrase in document.excerpt)
    score = (_COVERAGE_WEIGHT * coverage + _FIELD_WEIGHT * field
             + _PROXIMITY_WEIGHT * proximity + _PHRASE_WEIGHT * (1.0 if phrase else 0.0))
    return KeywordScore(score=round(score, 6), coverage=round(coverage, 6),
                        field=round(field, 6), proximity=round(proximity, 6),
                        phrase=phrase, passed_gate=True)


def score_keyword(keyword: str, title: str, excerpt: str = "", *,
                  min_coverage: float = DEFAULT_MIN_COVERAGE) -> KeywordScore:
    """单规则评分入口；批量筛选使用已编译的规则和共用文档。"""
    return score_prepared(compile_keyword(keyword), prepare_document(title, excerpt),
                          min_coverage=min_coverage)
