"""新调查按阶段限定模型输出，并在持久化前复核逐项证据判断。"""
import json

from pydantic import Field, create_model

from src.analysis.agent.models import (AgentAction, Analysis, Heading, CompletionIssue, PlanProposal, Reflection,
                              StrictModel, TaskResult)


class FindingAssessment(StrictModel):
    finding_index: int = Field(ge=0)
    supported: bool
    explanation: str = Field(min_length=1, max_length=500)


class ReviewAction(StrictModel):
    reflection: Reflection
    assessments: list[FindingAssessment] = Field(max_length=30)
    open_questions: AgentAction.model_fields["open_questions"].annotation = Field(default_factory=list, max_length=10)


class Synthesis(StrictModel):
    summary: str = Field(min_length=1, max_length=4000)
    finding_indices: list[int] = Field(max_length=30)
    limitations: list[str] = Field(max_length=20)
    visualizations: Analysis.model_fields["visualizations"].annotation = Field(max_length=8)


class ReportSynthesis(Synthesis):
    title: str = Field(min_length=1,max_length=120)
    headings: list[Heading] = Field(max_length=30)


def reviewed_findings(plan):
    findings = []
    for reviewed in plan.get("reviewed_results", {}).values():
        findings.extend(finding for finding in reviewed if finding not in findings)
    for task in plan["tasks"]:
        if task["status"] == "completed":
            findings.extend(finding for finding in task["result"]["findings"] if finding not in findings)
    return findings


def supported_findings(raw, plan):
    """保留逐条通过核验的发现，即使子任务仍有其他完成条件未满足。"""
    review = ReviewAction.model_validate_json(raw, strict=True)
    task = next(task for task in plan["tasks"] if task["id"] == plan["active_task_id"])
    available = set(plan["evidence_ids"])
    return [finding for assessment, finding in zip(sorted(review.assessments, key=lambda value: value.finding_index),
            task["result"]["findings"], strict=True)
            if assessment.supported and all(c["news_item_id"] in available for c in finding["citations"])]


def closing_reserve(snapshot):
    """为三次短请求预留输入与合计输出；单次调用仍按完整上限校验。"""
    return 3 * 5000 + snapshot["ai"]["max_tokens"]


def phase_output(phase, registry, *, closing=False, screening=False, report=False):
    if phase == "reflecting":
        return ReviewAction
    if phase in ("planning", "replanning"):
        fields = {"proposal": (PlanProposal, ...)}
    elif phase == "synthesis":
        fields = {"final": (ReportSynthesis if report else Synthesis, ...)}
    elif closing:
        fields = {"task_result": (TaskResult, ...)}
    else:
        fields = {"task_result": (TaskResult | None, None),
                  "replan_reason": (str | None, None),
                  "tool_calls": (registry.action_model().model_fields["tool_calls"].annotation,
                                 Field(default_factory=list, max_length=4))}
        if screening:
            fields = {"tool_calls": (fields["tool_calls"][0], Field(min_length=1, max_length=4))}
    fields["open_questions"] = (AgentAction.model_fields["open_questions"].annotation, Field(default_factory=list, max_length=10))
    return create_model("PhaseAction", __base__=StrictModel, **fields)


def decode_action(raw, output, plan):
    value = output.model_validate_json(raw, strict=True)
    if isinstance(value, ReviewAction):
        task = next(t for t in plan["tasks"] if t["id"] == plan["active_task_id"])
        findings = task["result"]["findings"]
        if sorted(a.finding_index for a in value.assessments) != list(range(len(findings))):
            raise CompletionIssue("必须逐条复核当前子任务的发现，每项恰好一次。")
        if any(not a.supported for a in value.assessments) and all(c.satisfied for c in value.reflection.checks):
            raise CompletionIssue("仍有发现缺乏支持，须指出未通过的完成条件并退回修正。")
        return AgentAction(reflection=value.reflection, open_questions=value.open_questions)
    if isinstance(getattr(value, "final", None), Synthesis):
        findings = reviewed_findings(plan)
        indices = value.final.finding_indices
        if isinstance(value.final, ReportSynthesis) and len(value.final.headings) != len(indices):
            raise CompletionIssue("每项已复核发现必须对应一个主题和小标题")
        if len(set(indices)) != len(indices) or any(i < 0 or i >= len(findings) for i in indices):
            raise CompletionIssue("最终发现索引须来自本轮已复核发现列表，且不能重复。")
        result = value.final.model_dump(mode="json", exclude={"finding_indices"})
        result["findings"] = [findings[i] for i in indices]
        return AgentAction.model_validate_json(json.dumps({"final": result, "open_questions": value.open_questions}), strict=True)
    return AgentAction.model_validate_json(value.model_dump_json(), strict=True)
