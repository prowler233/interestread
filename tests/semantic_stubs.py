"""仅编排测试使用的轻量语义筛选替身，不启动真实 BGE 推理。

真正的稠密+稀疏语义筛选由 test_workflow_preprocessing 和 test_semantic_filter 覆盖。
"""
from src.news.filter import KeywordFilter


class KeywordSemanticReranker:
    """在需要确定性分类的编排测试中沿用旧的词法规则作为语义替身。"""

    def __init__(self, settings):
        self.settings = settings

    def rerank(self, items, outcomes):
        matcher = KeywordFilter(self.settings)
        for index, outcome in enumerate(outcomes):
            if outcome.status == "kept":
                outcomes[index] = matcher.outcome(items[index], index)
        return outcomes
