import { onMounted, onUnmounted, ref } from "vue";
import { api, notify, signedOut } from "../../api";

export type Progress = {
  status: string;
  phase?: string;
  sources_done?: number;
  sources_total?: number;
  collected?: number;
  duplicate_urls?: number;
  resolved?: number;
  missing?: number;
  filtered?: number;
  not_kept_reasons?: Record<string, number>;
  kept?: number;
  failed?: number;
  failed_sources?: number;
  filter_failed?: number;
  error_count?: number;
  filter_excluded_count?: number;
  processing_error_count?: number;
  failed_source_count?: number;
  version?: number;
  target?: number | null;
  inflight?: number;
  inflight_stages?: Record<string, number>;
  inflight_high?: number | null;
  inflight_low?: number | null;
  inflight_paused?: boolean;
  stored: number;
  started_at?: string | null;
};
type Snapshot = { active: Record<string, Progress>; finished: string | null };

export function useWorkflowProgress(
  changed: () => Promise<void>,
  library = false,
  enabled = true,
) {
  const active = ref<Snapshot["active"]>({});
  const controller = new AbortController();
  let timer: number;
  let last = "";
  let retry = 1000;
  let disconnected = false;
  // 每个任务在一次页面会话中只提示一次新的处理错误，避免错误记录增长时连续刷屏。
  const alerted = new Set<string>();

  async function receive() {
    let reader: ReadableStreamDefaultReader<string> | undefined;
    let firstSnapshot = true;
    try {
      // 使用现有会话请求头，令牌不进入地址。
      const response = await fetch("/api/workflow/progress", {
        headers: { "X-InterestRead": "web", Accept: "text/event-stream" },
        credentials: "same-origin",
        cache: "no-store",
        signal: controller.signal,
      });
      if (response.status === 401) {
        signedOut();
        return;
      }
      if (!response.ok || !response.body) throw Error("进度连接不可用");
      reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
      let buffer = "";
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += value;
        const frames = buffer.split("\n\n");
        buffer = frames.pop()!;
        for (const frame of frames) {
          if (!frame.startsWith("data: ")) continue;
          const data: Snapshot = JSON.parse(frame.slice(6));
          retry = 1000;
          const previous = active.value;
          active.value = data.active;
          for (const [id, p] of Object.entries(previous)) {
            if (!data.active[id]) {
              const result = await api<{ status: string; summary: { filter?: { kept: number }; target_shortfall?: number } }>("/runs/" + id).catch(() => undefined);
              if (result && !["queued", "running", "paused"].includes(result.status)) {
                const kept = result.summary.filter?.kept ?? 0;
                notify(`任务 ${id.slice(0, 8)} ${result.status === "failed" ? "执行失败，请查看错误详情" : result.status === "cancelled" ? "已取消" : "已完成，保留 " + kept + " 条资讯"}` +
                  (result.summary.target_shortfall ? `，距目标还差 ${result.summary.target_shortfall} 条` : ""),
                  result.status === "failed" || result.status === "partial");
              }
            } else if ((((data.active[id].processing_error_count ?? 0) > (p.processing_error_count ?? 0)) ||
                        ((data.active[id].failed_source_count ?? 0) > (p.failed_source_count ?? 0))) && !alerted.has(id)) {
              alerted.add(id);
              const current = data.active[id];
              notify(`任务 ${id.slice(0, 8)} 出现处理异常 ${current.processing_error_count ?? 0}、整源失败 ${current.failed_source_count ?? 0}，请查看任务详情`, true);
            }
          }
          for (const id of alerted) if (!data.active[id]) alerted.delete(id);
          const key = JSON.stringify([
            data.finished,
            Object.entries(data.active).map(([id, p]) => [
              id,
              library ? p.stored : p.status, p.error_count, p.failed, p.version,
              p.filter_excluded_count, p.processing_error_count, p.failed_source_count,
            ]),
          ]);
          if (key !== last || disconnected || firstSnapshot)
            await changed();
          firstSnapshot = false;
          if (disconnected) notify("服务连接已恢复，任务状态已同步");
          disconnected = false;
          last = key;
        }
      }
    } catch {
      disconnected = true;
      retry = Math.min(15000, retry * 2);
    } finally {
      await reader?.cancel().catch(() => {});
    }
    if (!controller.signal.aborted) timer = window.setTimeout(receive, retry);
  }
  onMounted(() => {
    if (enabled) void receive();
  });
  onUnmounted(() => {
    controller.abort();
    clearTimeout(timer);
  });
  return active;
}
