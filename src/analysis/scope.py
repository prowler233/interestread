"""同一 Agent 调查的取证范围；策略保存在任务快照中。"""
from src.analysis.agent.models import CompletionIssue

EXTERNAL_TOOLS = frozenset(("collect_news", "refresh_sources", "search_sources", "web_search", "fetch_news_content"))


def apply_scope(analysis, scope):
    analysis["investigation_scope"] = scope
    policy = ("调查范围：仅资讯库。只使用库内资讯及已有缓存；禁止外部采集、搜索和正文补取。"
              if scope == "library" else
              "调查范围：综合调查。根据调查目标自主选择库内检索、平台采集或外部搜索，不规定固定工具顺序。"
              "直接阅读工具交付的标题、摘要及正文片段，并判断相关性；已有证据足够时直接分析。"
              "先用标题和摘要定位证据，仅在证据不足时按 URL 读取所需正文；独立来源可在同一轮并发检索。"
              "复用已交付证据、相同 URL 和既有工具结果，避免重复采集。")
    for key in ("prompt", "phase_common"):
        if key in analysis:
            analysis[key] += "\n" + policy
    for phase in analysis.get("phase_prompts", {}):
        analysis["phase_prompts"][phase] += "\n" + policy
    if scope == "library":
        analysis.update(collection=None, provider_search=None, content_fetch=None)
    return analysis


def require_external_access(store):
    scope = store.snapshot.get("investigation_scope")
    if scope == "library":
        raise CompletionIssue("仅资讯库模式禁止外部采集工具")
