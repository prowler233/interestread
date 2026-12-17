"""本地 BGE-M3 稠密 + 稀疏语义筛选；不读正文、不调用外部服务。"""
import logging
import threading

from src.news.embedding import HybridVector, hybrid_similarity

logger = logging.getLogger(__name__)
_QUERY_CACHE: dict[tuple[str, str], HybridVector] = {}
_QUERY_CACHE_LOCK = threading.Lock()


class HybridReranker:
    """把标题+来源摘要与每个小标题的主题描述和关键词做稠密/稀疏融合匹配。"""

    def __init__(self, settings, embedder):
        self.settings = settings
        self.embedder = embedder
        self.groups = settings.keyword.groups()
        self.threshold = float(getattr(settings, "hybrid_threshold", 0.56))
        self.dense_threshold = float(getattr(settings, "hybrid_dense_threshold", 0.8))
        self.dense_weight = float(getattr(settings, "hybrid_dense_weight", 0.6))
        self.sparse_weight = float(getattr(settings, "hybrid_sparse_weight", 0.4))
        if self.dense_weight <= 0 or self.sparse_weight <= 0:
            raise ValueError("稠密和稀疏权重必须都大于 0")
        if settings.keyword.topics:
            labels = {str(section.id): f"{topic.title} / {section.title}"
                      for topic in settings.keyword.topics for section in topic.sections}
            self.key_by_label = {label: key for key, label in labels.items()}
            self._texts = {
                str(section.id): [f"{topic.title} / {section.title}"]
                for topic in settings.keyword.topics for section in topic.sections
            }
        else:
            self.key_by_label = {key: key for key in self.groups}
            self._texts = {
                key: list(dict.fromkeys(" ".join(clause) for clause in clauses))
                for key, clauses in self.groups.items()
            }
        self.label_by_key = {key: label for label, key in self.key_by_label.items()}
        self.query_vectors: dict[str, list[HybridVector]] = {}

    @classmethod
    def create(cls, settings):
        """有明确主题时自动使用自带本地模型；模型缺失返回 None，由调用方报错。"""
        if not settings.keyword.groups():
            return None
        from src.news.embedding import LocalEmbedder, available
        if not available(settings):
            logger.warning("hybrid_embedding_model_missing")
            return None
        return cls(settings, LocalEmbedder(settings))

    def _encode(self, texts):
        encoder = getattr(self.embedder, "encode_hybrid", None)
        if encoder is not None:
            return encoder(texts)
        dense_vectors = self.embedder.encode(texts)
        return [HybridVector(dense=tuple(vector), sparse={}) for vector in dense_vectors]

    def _ensure_query_vectors(self):
        if self.query_vectors:
            return
        version = str(getattr(self.embedder, "version", ""))
        cache_prefix = f"{version}:hybrid-v1" if version else ""
        cached: dict[str, HybridVector] = {}
        if cache_prefix:
            with _QUERY_CACHE_LOCK:
                for texts in self._texts.values():
                    for text in texts:
                        if (cache_prefix, text) in _QUERY_CACHE:
                            cached[text] = _QUERY_CACHE[(cache_prefix, text)]
        missing = []
        for texts in self._texts.values():
            for text in texts:
                if text not in cached and text not in missing:
                    missing.append(text)
        if missing:
            vectors = self._encode(missing)
            for text, vector in zip(missing, vectors, strict=True):
                cached[text] = vector
            if cache_prefix:
                with _QUERY_CACHE_LOCK:
                    for text in missing:
                        _QUERY_CACHE[(cache_prefix, text)] = cached[text]
        self.query_vectors = {key: [cached[text] for text in texts]
                              for key, texts in self._texts.items()}

    @staticmethod
    def candidate_text(item) -> str:
        return f"{item.title}\n{item.source_excerpt or ''}".strip()

    def _candidate_keys(self, item) -> list[str]:
        """搜索来源只看命中查询所属的分类，其他来源可匹配全部主题。"""
        if not self.groups:
            return []
        if item.search_query:
            provenance = [tag for tag in item.search_tags if tag in self.groups]
            if provenance:
                return provenance
        return list(self.groups)

    def score(self, vector: HybridVector, prototypes) -> float:
        return max((hybrid_similarity(
            vector, prototype, dense_weight=self.dense_weight,
            sparse_weight=self.sparse_weight) for prototype in prototypes), default=0.0)

    def matches(self, vector: HybridVector, prototypes) -> bool:
        """融合分达标，或稠密余弦本身足够高（稀疏为 0 的跨语言匹配也能通过）。"""
        from src.news.embedding import dense_cosine
        for prototype in prototypes:
            dense = dense_cosine(vector.dense, prototype.dense)
            if (dense >= self.dense_threshold or
                    hybrid_similarity(vector, prototype, dense_weight=self.dense_weight,
                                      sparse_weight=self.sparse_weight) >= self.threshold):
                return True
        return False

    def rerank(self, items, outcomes):
        """对所有通过基础过滤的候选做稠密+稀疏语义判定并写入命中分类。"""
        if not self.groups or not outcomes:
            return outcomes
        targets = [index for index, outcome in enumerate(outcomes) if outcome.status == "kept"]
        if not targets:
            return outcomes
        self._ensure_query_vectors()
        vectors = self._encode([self.candidate_text(items[index]) for index in targets])
        for index, vector in zip(targets, vectors, strict=True):
            matched = [
                self.label_by_key.get(key, key)
                for key in self._candidate_keys(items[index])
                if self.matches(vector, self.query_vectors.get(key, ()))
            ]
            if matched:
                outcomes[index] = outcomes[index].model_copy(update={
                    "status": "kept", "reason": "语义匹配通过",
                    "tags": list(dict.fromkeys(matched)),
                })
            else:
                outcomes[index] = outcomes[index].model_copy(update={
                    "status": "excluded", "reason": "语义相似度不足", "tags": [],
                })
        return outcomes
