import type { PublicError } from "../../api";

export type WorkflowFailure = {
  id?: string;
  stage: string;
  source_id?: string | null;
  attempts?: number;
  error_count?: number;
  trace_id?: string | null;
  error?: PublicError | null;
};

export const workflowSteps = [
  { id: "search", label: "检索准备", stages: ["search"] },
  { id: "fetch", label: "来源采集", stages: ["fetch"] },
  { id: "parse", label: "数据解析", stages: ["parse"] },
  { id: "filter", label: "关键词筛选", stages: ["filter"] },
  { id: "content", label: "正文与整理", stages: ["content", "enrich"] },
  { id: "store", label: "结果保存", stages: ["store", "statistics"] },
  { id: "run", label: "任务执行", stages: ["run"] },
];

export function workflowStep(stage: string) {
  return workflowSteps.find(step => step.stages.includes(stage))?.id || "run";
}

export function workflowErrorCounts(failures: WorkflowFailure[], stageCounts?: Record<string, number>) {
  const counts: Record<string, number> = Object.fromEntries(workflowSteps.map(step => [step.id, 0]));
  if (stageCounts) {
    for (const [stage, count] of Object.entries(stageCounts)) counts[workflowStep(stage)]! += Math.max(0, count);
  } else {
    for (const failure of failures) counts[workflowStep(failure.stage)]! += failure.error_count || 1;
  }
  return counts;
}
