"""最终短结论的固定版式协议，不改变分析与引用的数据结构。"""
from src.analysis.agent.models import CompletionIssue

LABELS = ("结论", "依据", "待确认")


def brief_rows(summary):
    """只接受三行明确标签；老报告自由文本返回 None，原样兼容展示。"""
    lines = [line.strip() for line in summary.splitlines() if line.strip()]
    if len(lines) != len(LABELS):
        return None
    rows = []
    for label, line in zip(LABELS, lines):
        prefix = label + "："
        if not line.startswith(prefix):
            return None
        value = line[len(prefix):].strip()
        if not value or len(value) > 80:
            return None
        rows.append((label, value))
    return rows


def validate_brief_summary(analysis):
    if brief_rows(analysis.summary) is None:
        raise CompletionIssue("最终 summary 必须恰好三行：结论：…\\n依据：…\\n待确认：…。每行标签后内容非空且最多 80 字，尽量 40 字内；不要前言、列表或长段分析。")
