import { ref } from "vue";

export type User = { id: string; username: string; created_at: string };
export type Page<T> = { items: T[]; total: number };
export type PublicError = { code: string; category: string; title: string; message: string; suggestion: string; retryable: boolean };
export type TaskFailure = { id?: string; stage: string; source_id?: string; trace_id: string; attempts: number; error_count: number; occurred_at: string; error?: PublicError };
export type Key = {
  purpose: "analysis" | "search";
  provider: string;
  updated_at: string;
};
export type Settings = {
  preferences: {
    search_provider?: string | null;
    search_enabled?: boolean;
    analysis_provider?: string | null;
    analysis_model?: string | null;
    default_task_type: "agent" | "workflow" | null;
    notification_email: string | null;
  };
  defaults: {
    default_task_type: "agent" | "workflow";
    notification_email: string | null;
  };
  effective: {
    search_provider?: string | null;
    search_enabled?: boolean;
    analysis_provider?: string | null;
    analysis_model?: string | null;
    default_task_type: "agent" | "workflow";
    keyword: Workflow;
    source_ids: string[];
    notification_email: string | null;
  };
  devices: {
    id: string;
    name: string;
    capabilities: string[];
    trace_ids?: string[];
    bridge?: "connected" | "disconnected" | "missing" | "error";
    login_status: Record<string, string>;
    checked_at: string | null;
    usable: string[];
    source_ids: Record<string, string>;
    authorized: string[];
    seen_at: string | null;
  }[];
  feeds: { id: string; url: string; verified_at: string }[];
  sources: {
    id: string;
    name: string;
    channel: string;
    enabled: boolean;
    authorized: boolean;
    unavailable_reason: string | null;
    failure_reason?: string | null;
    login_status?: string | null;
    available?: boolean;
  }[];
  server: {
    retention: {
      archive_days: number;
      expire_days: number;
      cleanup_enabled: boolean;
    };
    platforms_enabled: boolean;
    credentials: Key[];
    llm: {
      default_provider: string;
      providers: { provider: string; models: string[]; protocol: import("./shared/llmProtocols").ModelProtocol }[];
      search: { provider: string; enabled: boolean; protocol?: string; providers?: {provider: string; name: string; protocol: string; documentation?: string}[] };
    };
  };
};
export const user = ref<User>();
export const security = ref<{
  is_admin: boolean;
  recovery_email: string | null;
}>();
export const adminPage = ["/admin", "/admin/login"].includes(location.pathname);
export async function loadSecurity() {
  security.value =
    await api<NonNullable<typeof security.value>>("/me/security");
}
export const settings = ref<Settings>();
export const notice = ref({ text: "", error: false });
let hide: number;
export function notify(text: string, error = false) {
  clearTimeout(hide);
  notice.value = { text, error };
  if (!error) hide = window.setTimeout(() => (notice.value.text = ""), 5500);
}
const channel =
  "BroadcastChannel" in window
    ? new BroadcastChannel("interestread-session")
    : null;
if (channel)
  channel.onmessage = (e) => {
    if (e.data === "changed") location.replace("/");
  };
window.addEventListener("pageshow", (e) => {
  if (e.persisted) location.reload();
});
export function signedOut() {
  channel?.postMessage("changed");
  location.replace(adminPage ? "/admin/login" : "/");
}
export class HttpError extends Error {
  constructor(
    public status: number,
    message: string,
    public error?: PublicError,
    public traceId?: string,
    public requestId?: string,
    public location?: string,
  ) {
    super(message);
  }
}
export const requestFailure = ref<HttpError>();
function recordRequestFailure(error: HttpError, path: string, method: string): never {
  const area = path.startsWith("/runs") ? "任务" : path.includes("/devices") || path.includes("/sources") || path.startsWith("/device") ? "信息源与设备" :
    path.startsWith("/news") ? "资讯库" : path.includes("/keys") ? "API 密钥" : path.startsWith("/auth") ? "登录与会话" : path.startsWith("/me") ? "个人设置" : "当前页面";
  error.location = area + " · " + ({ GET: "读取数据", POST: "提交操作", PUT: "保存设置", PATCH: "更新数据", DELETE: "删除操作" }[method] || "请求服务");
  requestFailure.value = error;
  throw error;
}
async function request(path: string, method: string, data?: unknown) {
  const headers: Record<string, string> = { "X-InterestRead": "web" };
  if (data) headers["Content-Type"] = "application/json";
  let response: Response;
  try { response = await fetch("/api" + path, {
    method,
    headers,
    credentials: "same-origin",
    cache: "no-store",
    body: data ? JSON.stringify(data) : undefined,
    signal: AbortSignal.timeout(30000),
  }); } catch (e) {
    const timeout = e instanceof DOMException && ["TimeoutError", "AbortError"].includes(e.name);
    recordRequestFailure(new HttpError(0, timeout ? "请求超时。请检查网络或稍后重试。" : "无法连接服务。请检查网络和服务是否运行。"), path, method);
  }
  if (!response.ok) {
    if (response.status === 401 && user.value) signedOut();
    const payload = await response.json().catch(() => ({}));
    const { detail } = payload;
    const problem: PublicError | undefined = payload.error && typeof payload.error.message === "string" &&
      typeof payload.error.title === "string" && typeof payload.error.suggestion === "string" ? payload.error : undefined;
    const fields = Array.isArray(detail) ? detail.slice(0, 5).map((item: { loc?: string[]; msg?: string }) =>
      (item.loc?.filter(p => p !== "body").join(".") || "输入") + "：" + (item.msg || "内容不符合要求")).join("；") : "";
    const fallback = response.status >= 500 ? "服务暂不可用，请稍后重试。" : "请检查输入内容或稍后重试。";
    const legacyMessage = typeof detail === "string" && !/^[a-f0-9-]{16,64}$/i.test(detail.trim()) ? detail : fallback;
    const retry = response.headers.get("Retry-After");
    recordRequestFailure(new HttpError(
      response.status,
      (problem ? problem.title + "：" + problem.message + (fields ? " " + fields : "") + " " + problem.suggestion :
        legacyMessage) +
        (retry ? "（" + retry + " 秒后可重试）" : ""),
      problem,
      payload.trace_id || response.headers.get("X-Trace-ID") || undefined,
      payload.request_id || response.headers.get("X-Request-ID") || undefined,
    ), path, method);
  }
  return response;
}
export async function api<T = void>(
  path: string,
  method = "GET",
  body?: unknown,
): Promise<T> {
  const r = await request(path, method, body);
  if (r.status === 204) return undefined as T;
  return r.json();
}
export async function session() {
  try {
    const r = await request("/me", "GET");
    user.value = await r.json();
    const ms =
      Date.parse(r.headers.get("X-Session-Expires-At") || "") -
      Date.parse(r.headers.get("Date") || "");
    if (Number.isFinite(ms))
      setTimeout(
        () => location.reload(),
        Math.min(2147483647, Math.max(1000, ms + 1000)),
      );
  } catch (e) {
    if (!(e instanceof HttpError && e.status === 401)) throw e;
  }
}
export async function login(body: { username: string; password: string }) {
  await api("/auth/web-login", "POST", body);
  await session();
  if (!user.value) throw Error("会话未保存，请使用 HTTPS 并允许本站 Cookie");
  channel?.postMessage("changed");
}
let settingsRequest = 0;
export async function loadSettings() {
  const current = ++settingsRequest;
  const next = await api<Settings>("/me/settings");
  if (current === settingsRequest) settings.value = next;
}
export async function download(id: string, report: boolean) {
  const r = await request(
    "/runs/" + id + (report ? "/report?download=true" : "/result"),
    "GET",
  );
  const a = document.createElement("a");
  a.href = URL.createObjectURL(await r.blob());
  a.download = id + (report ? ".html" : ".json");
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 30000);
}

// 同一操作的响应丢失时复用原任务 ID，明确成功后才为下一次操作生成新 ID。
const pending = new Map<string, string>();
export async function submit(path: string, body: object) {
  const key = JSON.stringify([path, body]);
  const run_id = pending.get(key) ?? crypto.randomUUID();
  pending.set(key, run_id);
  try {
      const result = await api<{ run_id: string; resolved_mode?: "agent" | "workflow" }>(
      path,
      "POST",
      { ...body, run_id },
    );
    pending.delete(key);
    return result;
  } catch (e) {
    if (e instanceof HttpError && e.status < 500 && e.status !== 408)
      pending.delete(key);
    throw e;
  }
}
export function website(url: string) {
  try {
    const u = new URL(url);
    if (["https:", "http:"].includes(u.protocol) && !u.username && !u.password)
      return u.href;
  } catch {}
}
export const date = (iso: string) =>
  new Date(iso).toLocaleString("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  });

export type Section = { id: string; title: string; keywords: string[] };
export type Topic = { id: string; title: string; sections: Section[] };
export type Workflow = {
  name: string;
  topics: Topic[];
  include: string[];
  exclude: string[];
};
export function workflow(value?: Workflow): Workflow {
  return Object.assign(
    { name: "Workflow", topics: [], include: [], exclude: [] },
    value ? JSON.parse(JSON.stringify(value)) : {},
  );
}
