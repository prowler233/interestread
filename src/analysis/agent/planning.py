"""串行 DAG 计划管理：模型提出建议，服务器校验并推进状态。"""
from typing import Literal

from pydantic import Field

from src.analysis.agent.models import Analysis, CompletionIssue, Finding, Reflection, StrictModel, TaskSpec


class PlannedTask(TaskSpec):
    status: Literal["pending", "running", "completed", "blocked"] = "pending"
    result: Analysis | None = None
    reviews: list[Reflection] = Field(default_factory=list)


class PlanState(StrictModel):
    phase: Literal["planning", "executing", "reflecting", "replanning", "synthesis"] = "planning"
    revision: int = 0
    tasks: list[PlannedTask] = Field(default_factory=list)
    active_task_id: str | None = None
    replans: int = 0
    reason: str = "初始调查计划"
    limitations: list[str] = Field(default_factory=list)
    evidence_ids: list[str] = Field(default_factory=list)
    open_questions: list[str] = Field(default_factory=list)
    reviewed_results: dict[str, list[Finding]] = Field(default_factory=dict, exclude_if=lambda value: not value)


class PlanManager:
    """纯状态转换器；由调用者在带执行权保护的事务内持久化结果。"""

    @staticmethod
    def dag(tasks):
        indexed = {task.id: task for task in tasks}
        if len(indexed) != len(tasks):
            raise CompletionIssue("子任务 ID 不能重复")
        visited, visiting = set(), set()

        def visit(key):
            if key not in indexed or key in visiting:
                raise CompletionIssue("依赖必须存在且 DAG 不能有环")
            if key in visited:
                return
            visiting.add(key)
            for dependency in indexed[key].depends_on:
                visit(dependency)
            visiting.remove(key)
            visited.add(key)

        for key in indexed:
            visit(key)

    @staticmethod
    def active(state):
        return next((task for task in state.tasks if task.id == state.active_task_id), None)

    @classmethod
    def schedule(cls, state):
        completed = {task.id for task in state.tasks if task.status == "completed"}
        ready = next((task for task in state.tasks if task.status == "pending"
                      and set(task.depends_on) <= completed), None)
        state.active_task_id = ready.id if ready else None
        state.evidence_ids = []
        if ready:
            ready.status = "running"
            state.phase = "executing"
        elif any(task.status == "pending" for task in state.tasks):
            state.phase, state.reason = "replanning", "剩余任务的前置条件无法满足"
        else:
            state.phase = "synthesis"

    @classmethod
    def advance(cls, current, action, evidence, limits):
        state = current.model_copy(deep=True)
        state.open_questions = list(action.open_questions)
        if action.plan is not None:
            raise CompletionIssue("DAG 模式不接受模型指定任务状态，请使用 proposal")
        if state.phase in ("planning", "replanning"):
            proposal = action.proposal
            if proposal is None:
                raise CompletionIssue("当前阶段只接受调查计划 proposal")
            cls.dag(proposal.tasks)
            if state.phase == "replanning" and state.replans >= limits.get("max_replans", 3):
                raise CompletionIssue("重规划次数已耗尽")
            completed = {task.id: task for task in state.tasks if task.status == "completed"}
            supplied = {task.id: task for task in proposal.tasks}
            for key, task in completed.items():
                if key not in supplied or supplied[key].model_dump() != TaskSpec.model_validate(
                        task.model_dump(include=set(TaskSpec.model_fields))).model_dump():
                    raise CompletionIssue("重规划不能删除或修改已完成任务")
            for task in state.tasks:
                if task.status != "completed" and task.id not in supplied:
                    state.limitations.append(f"重规划移除未完成任务：{task.description}")
            state.replans += state.phase == "replanning"
            state.revision += 1
            state.reason = proposal.reason
            state.tasks = [completed[task.id] if task.id in completed else PlannedTask(**task.model_dump())
                           for task in proposal.tasks]
            cls.schedule(state)
        elif state.phase == "executing":
            task = cls.active(state)
            if action.replan_reason:
                state.phase, state.reason = "replanning", action.replan_reason
            elif action.task_result is not None:
                result = action.task_result
                if result.task_id != task.id:
                    raise CompletionIssue("只能提交服务器分配的当前子任务")
                cls.citations([c for f in result.analysis.findings for c in f.citations], evidence)
                task.result = result.analysis
                if result.blocked_reason:
                    task.status = "blocked"
                    state.phase, state.reason = "replanning", result.blocked_reason
                    state.limitations.append(f"{task.description}：{result.blocked_reason}")
                else:
                    state.phase = "reflecting"
            elif not action.tool_calls:
                raise CompletionIssue("当前子任务须调用工具、提交 task_result 或请求重规划")
        elif state.phase == "reflecting":
            task, review = cls.active(state), action.reflection
            if review is None or review.task_id != task.id:
                raise CompletionIssue("复核阶段只接受当前子任务的 reflection")
            if sorted(check.condition_index for check in review.checks) != list(range(len(task.completion_conditions))):
                raise CompletionIssue("复核须逐项覆盖全部完成条件，不能遗漏或重复")
            for check in review.checks:
                cls.citations(check.citations, evidence)
                if check.satisfied and (not check.citations or any(
                        str(c.news_item_id) not in state.evidence_ids for c in check.citations)):
                    allowed = ", ".join(state.evidence_ids[:20])
                    raise CompletionIssue("通过条件必须引用当前任务实际读取的证据。允许的来源 ID：" +
                        (allowed if allowed else "无；本轮不能通过任何条件，应将 satisfied 设为 false 并说明证据缺失") +
                        "。无法取得合格引文时不要继续标记 satisfied=true。")
            task.reviews.append(review)
            if all(check.satisfied for check in review.checks) and task.result.findings:
                task.status = "completed"
                cls.schedule(state)
            elif len(task.reviews) >= limits.get("max_reflections", 2):
                task.status = "blocked"
                state.phase, state.reason = "replanning", "子任务证据复核未通过"
                state.limitations.append(f"证据复核未通过：{task.description}")
            else:
                state.phase = "executing"
        else:
            if action.final is None:
                raise CompletionIssue("调查结束，只接受最终综合分析")
            cls.citations([c for f in action.final.findings for c in f.citations], evidence)
            if (state.limitations or action.open_questions or any(task.status != "completed" for task in state.tasks)) and not action.final.limitations:
                raise CompletionIssue("存在未完成调查或计划调整，最终分析必须说明限制")
        if state.phase == "replanning" and state.replans >= limits.get("max_replans", 3):
            state.limitations.append("重规划次数已耗尽，剩余子任务无法完成")
            for task in state.tasks:
                if task.status != "completed":
                    task.status = "blocked"
            state.active_task_id, state.phase = None, "synthesis"
        return state

    @staticmethod
    def citations(citations, evidence):
        for citation in citations:
            source = evidence.get(str(citation.news_item_id))
            if not source or not citation.quote.strip() or not any(citation.quote in text for text in source["texts"]):
                raise CompletionIssue(f"来源 {citation.news_item_id} 的引文未匹配实际返回原文。请从该来源返回的 texts/原文摘录逐字复制，不要改写、拼接或添加省略号；找不到原文时删除该引用并将对应条件标为未通过，不要重复提交相同引文。")
