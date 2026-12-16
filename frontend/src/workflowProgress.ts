import { onMounted, onUnmounted, ref } from "vue";
import { signedOut } from "./api";

type Progress = {
  status: string;
  phase?: string;
  sources_done?: number;
  sources_total?: number;
  collected?: number;
  resolved?: number;
  missing?: number;
  filtered?: number;
  kept?: number;
  failed?: number;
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

  async function receive() {
    let reader: ReadableStreamDefaultReader<string> | undefined;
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
          active.value = data.active;
          const key = JSON.stringify([
            data.finished,
            Object.entries(data.active).map(([id, p]) => [
              id,
              library ? p.stored : p.status,
            ]),
          ]);
          if (key !== last && (last || Object.keys(data.active).length))
            await changed();
          last = key;
        }
      }
    } catch {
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
