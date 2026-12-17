"""标题/描述的词法相关性：词元覆盖闸门 + BM25。不读正文、不调用模型。"""
from collections import Counter
from dataclasses import dataclass, field
import math
import re
import unicodedata

# CJK 连续文本切成重叠二元词元（Lucene cjk 做法），其他文字按整词切分。
_CJK_SPLIT_RE = re.compile(r"([\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af]+)")
_WORD_RE = re.compile(r"[a-z0-9]+")
_MIN_COVERAGE = 0.6
MIN_CORPUS_DOCUMENTS = 20


def _fold(text: str) -> str:
    return unicodedata.normalize("NFKC", text).casefold()


def tokenize(text: str) -> list[str]:
    """按文字系统切分标题/摘要：中文等无空格文字用重叠二元词元，英文按整词。"""
    tokens = []
    for run in _CJK_SPLIT_RE.split(_fold(text or "")):
        if not run:
            continue
        if _CJK_SPLIT_RE.fullmatch(run):
            tokens.extend([run] if len(run) == 1 else
                          [run[i:i + 2] for i in range(len(run) - 1)])
        else:
            tokens.extend(_WORD_RE.findall(run))
    return tokens


def keyword_score(keyword: str, text: str) -> float:
    """0..1 的轻量词元覆盖率；长中文关键词可由部分词元覆盖通过。"""
    return keyword_coverage(frozenset(tokenize(keyword)), set(tokenize(text)))


def keyword_coverage(wanted: frozenset[str], have: set[str]) -> float:
    if any(token.isascii() and token not in have for token in wanted):
        return 0.0
    matched = len(wanted & have)
    if matched == 0:
        return 0.0
    if matched == len(wanted):
        return 1.0
    if matched < 2:
        return 0.0
    coverage = matched / len(wanted)
    return coverage if coverage >= _MIN_COVERAGE else 0.0


def keyword_matches(keyword: str, text: str) -> bool:
    return keyword_score(keyword, text) > 0


@dataclass(frozen=True)
class BM25Corpus:
    """近期资讯标题/摘要得到的轻量统计；没有历史语料时为空语料。"""
    documents: int = 0
    document_frequency: dict[str, int] = field(default_factory=dict)
    average_length: float = 0.0
    title_weight: float = 2.0


def build_corpus(documents, *, title_weight: float = 2.0) -> BM25Corpus:
    """从 (title, description) 可迭代对象构建 BM25 语料统计。"""
    df = Counter()
    total_length = 0
    count = 0
    for title, description in documents:
        title_tokens = tokenize(title)
        description_tokens = tokenize(description)
        total_length += title_weight * len(title_tokens) + len(description_tokens)
        df.update(set(title_tokens) | set(description_tokens))
        count += 1
    return BM25Corpus(
        documents=count, document_frequency=dict(df),
        average_length=(total_length / count if count else 0.0),
        title_weight=title_weight,
    )


class BM25Document:
    """同一标题/摘要的词频可用于多个查询。"""

    def __init__(self, title_tokens, description_tokens, corpus: BM25Corpus | None, *,
                 k1: float, b: float, title_weight: float | None):
        self.corpus = corpus
        self.title_counts = Counter(title_tokens)
        self.description_counts = Counter(description_tokens)
        self.title_weight = title_weight if title_weight is not None else (
            corpus.title_weight if corpus else 2.0)
        length = self.title_weight * len(title_tokens) + len(description_tokens)
        average = (corpus.average_length if corpus else 0.0) or float(length) or 1.0
        self.normalization = k1 * (1.0 - b + b * length / average)
        self.saturation = k1 + 1.0

    def score(self, query_tokens) -> float:
        score = 0.0
        for token in query_tokens:
            frequency = self.title_weight * self.title_counts.get(token, 0) + self.description_counts.get(token, 0)
            if not frequency:
                continue
            idf = 1.0
            if self.corpus and self.corpus.documents >= MIN_CORPUS_DOCUMENTS:
                df = self.corpus.document_frequency.get(token, 0)
                idf = math.log(1.0 + (self.corpus.documents - df + 0.5) / (df + 0.5))
            score += idf * frequency * self.saturation / (frequency + self.normalization)
        return score


def bm25_score(query: str, title: str, description: str, corpus: BM25Corpus | None, *,
               k1: float = 1.5, b: float = 0.75,
               title_weight: float | None = None) -> float:
    document = BM25Document(tokenize(title), tokenize(description), corpus,
                            k1=k1, b=b, title_weight=title_weight)
    return document.score(dict.fromkeys(tokenize(query)))
