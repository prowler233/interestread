"""对最终报告做可复算的引用检查，人工判断与自动统计分开保存。"""
import hashlib
import json
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from src.db.database import now
from src.db.tables import processing_runs, report_reviews
from src.service.analysis_service import analysis_result
from src.service.run_service import RunResultUnavailable, require_run


class ReportPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: Literal[1]
    domain_limit: int = Field(ge=1, le=20)
    min_cited_items: int = Field(ge=1, le=10)
    rubric: dict[Literal["supported", "contradicted", "uncertain"], str] = Field(min_length=3)


class ReportPolicyUnavailable(RuntimeError):
    """服务端共享规则缺失或无效。"""


def report_policy():
    path = Path(__file__).resolve().parents[2] / "config" / "report_policy.json"
    try:
        return ReportPolicy.model_validate_json(path.read_bytes())
    except (OSError, ValueError):
        raise ReportPolicyUnavailable("请检查服务器 config/report_policy.json") from None


def result_hash(result):
    payload = {"run_id": str(result.run_id), "analysis": result.analysis.model_dump(mode="json"),
               "sources": result.sources, "presentation": result.presentation}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def evaluate(result, review=None):
    policy = report_policy()
    sources = {str(item["news_item_id"]) for item in result.sources}
    counts = [len({str(c.news_item_id) for c in finding.citations if str(c.news_item_id) in sources})
              for finding in result.analysis.findings]
    verdicts = review["verdicts"] if review else []
    return {"result_hash": result_hash(result), "policy": policy.model_dump(),
            "findings": len(counts), "cited_items_per_finding": counts,
            "with_source": sum(n > 0 for n in counts),
            "meeting_citation_target": sum(n >= policy.min_cited_items for n in counts),
            "limitations": len(result.analysis.limitations), "review": review,
            "review_counts": {key: verdicts.count(key) for key in policy.rubric} if review else None}


async def saved_review(sessions, result):
    table = report_reviews.c
    async with sessions() as session:
        return await session.scalar(select(table.verdicts).where(
            table.run_id == result.run_id, table.result_hash == result_hash(result)))


async def report_evaluation(sessions, run_id, *, owner_id, body=None):
    run = await require_run(sessions, run_id, owner_id=owner_id)
    result = await analysis_result(sessions, run_id, run=run, owner_id=owner_id)
    if run["resolved_mode"] != "agent" or not result.analysis:
        raise RunResultUnavailable("该任务没有可评测的分析结果")
    if body is None:
        return evaluate(result, await saved_review(sessions, result))
    if owner_id is None or body.result_hash != result_hash(result):
        raise RunResultUnavailable("请用个人账户重新读取对应版本的报告")
    if len(body.verdicts) != len(result.analysis.findings):
        raise RunResultUnavailable("请按报告顺序逐项复核所有发现")
    review = body.model_dump(exclude={"result_hash"})
    metrics = evaluate(result, review)
    async with sessions.begin() as session:
        # 与恢复/重新执行互斥，旧页面不能对新结果写入复核。
        runs = processing_runs.c
        current = await session.scalar(select(runs.execution_version).where(
            runs.id == run_id, runs.owner_id == owner_id, runs.status == run["status"]).with_for_update())
        if current != run["execution_version"]:
            raise RunResultUnavailable("任务已变化，请重新获取分析结果")
        values = {"verdicts": review, "updated_at": now()}
        await session.execute(insert(report_reviews).values(run_id=run_id, result_hash=body.result_hash, **values)
            .on_conflict_do_update(index_elements=["run_id", "result_hash"], set_=values))
    return metrics
