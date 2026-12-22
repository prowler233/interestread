"""对已交付且保留的证据做可复算统计，拒绝任意模型数值。"""
import hashlib
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from src.analysis.agent.models import CompletionIssue
from src.db.tables import analysis_tool_calls
from src.reports.visualization import COMPONENTS

PROTOCOL = "evidence_views_v1"
SCOPE = "仅统计本次调查明确选取的已保留资讯，按资讯 ID 去重；不是全网规模、民意比例或传播影响。"


def calculate(evidence, identities, group_by):
    """按真实字段统计；未知日期单列，不把采集时间伪装成发布时间。"""
    if len(identities) != len(set(identities)):
        raise ValueError("统计样本不能重复")
    groups, provenance = defaultdict(list), []
    for identity in sorted(identities):
        item = evidence.get(identity, {})
        if item.get("screening", {}).get("status") != "keep" or not item.get("screening_input"):
            raise ValueError("只允许统计本会话已交付且保留的资讯")
        fields = item["screening_input"]
        snapshot = item.get("library_snapshot") or item.get("snapshot", {})
        if group_by == "total":
            label = "选取资讯"
        elif group_by in ("source", "channel"):
            label = str((fields.get("source_id") or snapshot.get("source")) if group_by == "source" else
                        (fields.get("channel") or snapshot.get("channel")))
            if label == "None":
                label = "未知"
        elif group_by == "published_day":
            value = fields.get("published_at") or snapshot.get("published_at")
            try:
                date = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                label = date.astimezone(timezone(timedelta(hours=8))).date().isoformat() if date.tzinfo else "未知日期"
            except (ValueError, TypeError):
                label = "未知日期"
        else:
            raise ValueError("不支持的统计维度")
        groups[label].append(identity)
        provenance.append({"news_item_id": identity, "title": item["title"], "url": item["url"], "group": label})
    if not identities or len(groups) > 31:
        raise ValueError("没有统计样本或分组超过 31，请缩小范围")
    rows = [{"label": label, "value": len(ids), "news_item_ids": ids} for label, ids in sorted(groups.items())]
    dataset = {"group_by": group_by, "unit": "篇", "sample_size": len(identities), "rows": rows,
               "scope": SCOPE, "timezone": "UTC+08:00", "provenance": provenance}
    dataset["dataset_id"] = hashlib.sha256(json.dumps(dataset, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return dataset


class StatisticsService:
    def __init__(self, store):
        self.store = store

    async def revision(self):
        state = await self.store.state()
        return hashlib.sha256(json.dumps(state["evidence"], sort_keys=True, ensure_ascii=False).encode()).hexdigest()

    async def statistics(self, args):
        state = await self.store.state()
        if any(item.get("screening", {}).get("status") == "pending" for item in state["evidence"].values()):
            raise ValueError("请先完成已交付候选的筛选")
        dataset = calculate(state["evidence"], [str(value) for value in args.news_item_ids], args.group_by)
        # 模型只需要有界数据、依据 ID 和复算标识；来源标题与 URL 在最终提交时由服务器补齐。
        return {key: value for key, value in dataset.items() if key != "provenance"}


async def build_presentation(session, session_id, snapshot, state, analysis):
    """仅接受实际成功交付过且仍可复算的数据，最终提交时冻结完整来源。"""
    views = analysis.visualizations
    if not views:
        return {"protocol": PROTOCOL, "components": [], "datasets": []}
    if snapshot.get("presentation_protocol") != PROTOCOL:
        raise CompletionIssue("此历史任务未开放可视化协议，请使用原分析输出。")
    results = (await session.execute(select(analysis_tool_calls.c.result).where(
        analysis_tool_calls.c.session_id == session_id, analysis_tool_calls.c.name == "analyze_evidence",
        analysis_tool_calls.c.status == "success"))).scalars().all()
    available = {result.get("dataset_id"): result for result in results if not result.get("truncated")}
    datasets, components, seen = {}, [], set()
    for view in views:
        saved = available.get(view.dataset_id)
        if not saved:
            raise CompletionIssue("图表数据必须来自本会话 analyze_evidence 成功返回的完整数据集。")
        try:
            ids = [identity for row in saved["rows"] for identity in row["news_item_ids"]]
            dataset = calculate(state["evidence"], ids, saved["group_by"])
        except (ValueError, KeyError) as exc:
            raise CompletionIssue("统计样本已失效，请重新筛选并计算。") from exc
        if dataset["dataset_id"] != view.dataset_id:
            raise CompletionIssue("统计依据已改变，请重新调用 analyze_evidence。")
        definition = COMPONENTS[view.component]
        rows = dataset["rows"]
        if (dataset["group_by"] not in definition["group_by"] or not definition["min_rows"] <= len(rows) <= definition["max_rows"]
                or (view.component == "line" and any(row["label"] == "未知日期" for row in rows))):
            raise CompletionIssue("当前数据不适合所选组件；未知日期不能进入时间图，单一类别不画对比图。")
        if view.component == "line" and any(
                (datetime.fromisoformat(right["label"]) - datetime.fromisoformat(left["label"])).days != 1
                for left, right in zip(rows, rows[1:])):
            raise CompletionIssue("时间图需要连续日期的数据；当前样本日期不连续，请使用数据表。")
        if any(index < 0 or index >= len(analysis.findings) for index in view.finding_indices):
            raise CompletionIssue("图表关联的 finding_indices 超出最终发现范围。")
        signature = (view.component, view.dataset_id)
        if signature in seen:
            raise CompletionIssue("请合并重复图表，不用同一组件重复展示相同数据。")
        seen.add(signature)
        datasets[view.dataset_id] = dataset
        components.append(view.model_dump(mode="json"))
    return {"protocol": PROTOCOL, "components": components, "datasets": list(datasets.values())}
