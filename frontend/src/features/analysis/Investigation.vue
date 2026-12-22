<script setup lang="ts">
import TraceDetails from "../../shared/TraceDetails.vue";
import ErrorCard from "../../shared/ErrorCard.vue";
import type { PublicError, TaskFailure } from "../../api";
import { computed, onMounted, onUnmounted, ref, watch } from "vue";
import {
  ArrowLeft,
  RefreshCw,
  Download,
  Check,
  Clock3,
  ExternalLink,
  ListChecks,
  BookOpen,
  ChartColumn,
  Activity,
  MessageSquare,
} from "@lucide/vue";
import { api, date, download, website, type Page } from "../../api";
import NewsPicker from "../../shared/NewsPicker.vue";
import Pager from "../../shared/Pager.vue";
import ProgressMeter from "../../shared/ProgressMeter.vue";

type Source = { news_item_id: string; title: string; url: string };
type Call = {
  id: string;
  name: string;
  status: string;
  task_id: string | null;
  started_at: string | null;
  attempts: number;
  reused: number;
  trace_id: string | null;
};
type Task = {
  id: string;
  description: string;
  status: string;
  depends_on: string[];
  completion_conditions: string[];
};
type Progress = {
  status: string;
  question: string;
  trace_id: string;
  started_at: string;
  finished_at: string | null;
  termination_reason: string | null;
  termination_error?: PublicError | null;
  expired: boolean;
  report_ready: boolean;
  plan: { phase: string; replans: number; tasks: Task[] } | null;
  tools: Page<Call> | null;
  screening: Record<string, number> | null;
  retained: Source[];
  conversation: {
    question_index: number;
    original_question?: string;
    parent_run_id?: string;
    next_run_id?: string;
    can_followup: boolean;
    blocked_reason: string | null;
    tokens_used: number;
    compression_threshold: number;
    context_tokens_upper_bound: number | null;
    context_activity?: { archives: number; reads: number; compactions: number; compression_failures: number };
  };
};
type Result = {
  analysis: {
    summary: string;
    findings: {
      text: string;
      citations: { news_item_id: string; quote: string }[];
    }[];
  };
  sources: Source[];
  presentation?: { datasets: { provenance: Source[] }[] } | null;
};
type Exchange = { selected_news?: { news_item_id: string; title: string }[]; run_id: string; question: string; answer: string | null; status: string; started_at: string };
const exchanges = ref<Exchange[]>([]);
const dialogueTotal = ref(0);
const dialogueBusy = ref(false);
const dialogueError = ref("");
const props = defineProps<{ id: string; initialTab?: "chat" | "report" }>();
const path = "/runs/" + props.id;
const followup = ref("");
const selectedNews = ref<{ id: string; title: string }[]>([]);
const asking = ref(false);
const followupError = ref("");
let followupRequest: { question: string; request_id: string; selected_news_ids: string[] } | undefined;
async function askFollowup() {
  const question = followup.value.trim() || (selectedNews.value.length ? "请结合所选事件继续调查，梳理关键事实并给出证据来源。" : "");
  const selected_news_ids = selectedNews.value.map(item => item.id);
  if (!question || asking.value || !data.value?.conversation?.can_followup) return;
  if (followupRequest?.question !== question || JSON.stringify(followupRequest.selected_news_ids) !== JSON.stringify(selected_news_ids))
    followupRequest = { question, request_id: crypto.randomUUID(), selected_news_ids };
  asking.value = true;
  followupError.value = "";
  try {
    const created = await api<{ run_id: string }>(path + "/analysis/questions", "POST", followupRequest);
    location.hash = "investigation/" + created.run_id + "/chat";
  } catch (e) {
    followupError.value = e instanceof Error ? e.message : "无法提交追问，请重试";
    await refresh();
  } finally {
    asking.value = false;
  }
}
const status: Record<string, string> = {
  queued: "排队中",
  running: "执行中",
  paused: "已暂停",
  success: "已完成",
  partial: "部分完成",
  failed: "失败",
  cancelled: "已取消",
  completed: "已完成",
  pending: "等待中",
  blocked: "受阻",
};
const phases: Record<string, string> = {
  planning: "制定计划",
  executing: "执行调查",
  reflecting: "复核证据",
  replanning: "调整计划",
  synthesis: "综合结论",
};
const stageLabels: Record<string, string> = {
  search: "搜索条件生成",
  fetch: "搜索请求 / 命令执行",
  parse: "数据解析",
  content: "正文获取",
  filter: "关键词筛选",
  enrich: "AI 补全",
  statistics: "统计汇总",
  store: "数据库写入",
  run: "任务运行",
  tool_retry: "工具重试",
  model: "模型调用",
  tool: "工具调用",
  model_validation: "模型输出校验",
  analysis_retry_exhausted: "模型重试耗尽",
  analysis_hook: "执行钩子",
  agent_loop: "Agent 循环",
};
const stageLabel = (stage: string) => stageLabels[stage] ?? stage;
const tools: Record<string, string> = {
  search_news: "检索资讯",
  read_news: "读取正文",
  refresh_sources: "刷新来源",
  search_sources: "平台搜索",
  web_search: "全网搜索",
  fetch_news_content: "补取正文",
  screen_news: "筛选证据",
  list_screening: "查看取舍",
  analyze_evidence: "统计证据",
  list_visual_components: "选择图表",
  list_sources: "查看来源",
  read_context: "回读历史上下文",
  compact_context: "压缩上下文",
};
const tabs = [
  ["chat", "Agent 对话", MessageSquare],
  ["plan", "执行过程", ListChecks],
  ["sources", "证据来源", BookOpen],
  ["report", "可视化报告", ChartColumn],
] as const;
const tab = ref<"chat" | "plan" | "sources" | "report">(props.initialTab ?? "chat");
function selectView(view: typeof tab.value) {
  if (view === "chat") { location.hash = "agent/" + props.id; return; }
  tab.value = view;
}
watch(() => props.initialTab, value => { if (value) { tab.value = value; } });
watch(tab, value => { if (value === "chat") loadDialogue(); });
const data = ref<Progress>(),
  result = ref<Result>(),
  busy = ref(false),
  changing = ref(false),
  failure = ref("");
const errors = ref<TaskFailure[]>([]);
const offset = ref(0),
  limit = 10,
  stamp = ref(0);
const active = computed(() =>
  ["queued", "running"].includes(data.value?.status ?? ""),
);
const paused = computed(() => data.value?.status === "paused");
const canSend = computed(() => !!data.value?.conversation?.can_followup && !asking.value);
const composerHint = computed(() => data.value?.conversation?.blocked_reason ||
  (canSend.value ? "可结合本轮报告继续提问，已有证据会沿用。" : "正在读取会话状态…"));
async function loadDialogue(older = false) {
  if (dialogueBusy.value || disposed) return;
  dialogueBusy.value = true;
  dialogueError.value = "";
  try {
    const page = await api<Page<Exchange>>(path + "/analysis/dialogue?limit=20&offset=" + (older ? exchanges.value.length : 0));
    if (disposed) return;
    const merged = new Map(exchanges.value.map(item => [item.run_id, item]));
    for (const item of page.items) merged.set(item.run_id, item);
    exchanges.value = [...merged.values()].sort((a, b) => a.started_at.localeCompare(b.started_at) || a.run_id.localeCompare(b.run_id));
    dialogueTotal.value = page.total;
  } catch (e) {
    dialogueError.value = e instanceof Error ? e.message : "无法读取对话记录";
  } finally { dialogueBusy.value = false; }
}
const tasks = computed(() => data.value?.plan?.tasks ?? []);
const completed = computed(
  () => tasks.value.filter((t) => t.status === "completed").length,
);
const references = computed(
  () => new Map(result.value?.sources.map((s) => [s.news_item_id, s])),
);
const samples = computed(
  () =>
    new Set(
      result.value?.presentation?.datasets.flatMap((d) =>
        d.provenance.map((s) => s.news_item_id),
      ),
    ),
);
const cited = computed(
  () =>
    new Set(
      result.value?.analysis.findings.flatMap((f) =>
        f.citations.map((c) => c.news_item_id),
      ),
    ),
);
const elapsed = computed(() => {
  const d = data.value;
  if (!d) return "—";
  const seconds = Math.max(
    0,
    Math.floor(
      ((d.finished_at ? Date.parse(d.finished_at) : stamp.value) -
        Date.parse(d.started_at)) /
        1000,
    ),
  );
  return seconds < 60
    ? seconds + " 秒"
    : Math.floor(seconds / 60) + " 分 " + (seconds % 60) + " 秒";
});
let timer: number,
  disposed = false;
async function refresh(start = offset.value) {
  if (busy.value || disposed) return;
  clearTimeout(timer);
  busy.value = true;
  failure.value = "";
  try {
    const p = await api<Progress>(
      path + "/analysis/progress?limit=" + limit + "&offset=" + start,
    );
    if (disposed) return;
    stamp.value = Date.now();
    data.value = p;
    offset.value = start;
    if (p.report_ready && !result.value)
      result.value = await api<Result>(path + "/result");
    if (!active.value) {
      errors.value = (
        await api<Page<(typeof errors.value)[number]>>(path + "/errors")
      ).items;
    } else {
      errors.value = [];
      result.value = undefined;
    }
    if (tab.value === "chat") await loadDialogue();
  } catch (e) {
    failure.value = e instanceof Error ? e.message : "无法读取调查进度";
  } finally {
    busy.value = false;
    if (!disposed && active.value && !document.hidden && !failure.value)
      timer = window.setTimeout(() => refresh(), 6000);
  }
}
function visible() {
  if (document.hidden) clearTimeout(timer);
  else if (active.value || failure.value) refresh();
}
async function change(action: "cancel" | "pause" | "resume") {
  if (changing.value || busy.value) return;
  if (action === "cancel" && !confirm("确认取消这次调查？")) return;
  changing.value = true;
  try {
    await api(path + "/" + action, "POST");
    await refresh(0);
  } finally {
    changing.value = false;
  }
}
onMounted(() => {
  document.addEventListener("visibilitychange", visible);
  refresh();
});
onUnmounted(() => {
  disposed = true;
  clearTimeout(timer);
  document.removeEventListener("visibilitychange", visible);
});
</script>

<template>
  <section class="investigation">
    <div class="row heading">
      <a class="flex" href="#agent"><ArrowLeft />新对话</a>
      <div class="flex">
        <button v-if="active" class="soft" :disabled="changing || busy" @click="change('pause')">
          暂停调查
        </button>
        <button v-if="active || paused" class="soft" :disabled="changing || busy" @click="change('cancel')">
          取消调查
        </button>
        <button v-if="(paused && !data?.expired) || data?.status === 'failed'"
          class="soft" :disabled="changing || busy" @click="change('resume')">
          {{ paused ? "继续调查" : "恢复调查" }}
        </button>
        <button class="soft" :disabled="busy" @click="refresh()">
          <RefreshCw />刷新
        </button>
      </div>
    </div>
    <p v-if="failure" class="alert" role="alert">{{ failure }} · 请刷新重试</p>
    <div v-else-if="!data" class="center">正在读取调查进度…</div>
    <template v-if="data">
      <div class="flex">
        <b :class="['badge', data.status]">{{ status[data.status] }}</b>
        <small v-if="active && data.plan">{{ phases[data.plan.phase] }}</small>
        <small
          v-if="
            !active &&
            data.termination_reason &&
            data.termination_reason !== 'completed'
          "
          >{{ data.termination_error?.title || '本轮调查未完整结束' }}</small
        >
        <small>{{ date(data.started_at) }} 提交</small>
      </div>
      <h2>{{ data.question || "Agent 调查" }}</h2>
      <ErrorCard v-if="data.termination_error" :error="data.termination_error" :trace-id="data.trace_id" />
      <div class="switcher" aria-label="调查视图">
        <button v-for="[key, label, icon] in tabs" :key="key" :aria-pressed="tab === key"
          @click="selectView(key)">
          <component :is="icon" />{{ label }}
        </button>
      </div>
      <div v-if="tab === 'chat'" class="card conversation">
        <div class="row">
          <h3>Agent 对话</h3>
          <small>围绕同一事件继续调查</small>
        </div>
        <p>报告中的内容可以继续追问，也可以提出新的核实方向。</p>
        <button v-if="exchanges.length < dialogueTotal" class="soft" :disabled="dialogueBusy" @click="loadDialogue(true)">加载更早的对话</button>
        <p v-if="dialogueError" class="alert" role="alert">{{ dialogueError }} <button class="link" @click="loadDialogue()">重新加载对话</button></p>
        <p v-if="dialogueBusy && !exchanges.length" role="status">正在读取对话记录…</p>
        <div class="dialogue" aria-label="Agent 对话记录">
          <template v-for="exchange in exchanges" :key="exchange.run_id">
            <div class="bubble question"><small>你 · {{ date(exchange.started_at) }}</small><p>{{ exchange.question }}</p><ul v-if="exchange.selected_news?.length" aria-label="本轮选择的事件"><li v-for="item in exchange.selected_news" :key="item.news_item_id">{{ item.title }}</li></ul></div>
            <div class="bubble answer">
              <small>Agent · {{ status[exchange.status] }}</small>
              <p>{{ exchange.answer || (['queued', 'running'].includes(exchange.status) ? '正在调查，回答生成后会显示在这里。' : exchange.status === 'paused' ? '调查已暂停，继续调查后生成回答。' : '本轮没有生成回答，可查看执行过程。') }}</p>
              <a :href="'#investigation/' + exchange.run_id + '/report'">查看本轮报告与证据 →</a>
            </div>
          </template>
          <div v-if="!exchanges.length && !dialogueBusy" class="bubble question"><small>当前问题</small><p>{{ data.question }}</p></div>
        </div>
        <a v-if="data.conversation?.next_run_id" class="latest" :href="'#investigation/' + data.conversation.next_run_id + '/chat'">前往后续对话继续提问 →</a>
        <form class="composer" @submit.prevent="askFollowup">
          <NewsPicker v-model="selectedNews" :disabled="!canSend" />
          <label :for="'followup-' + id">{{ selectedNews.length ? "补充你想了解的问题（可选）" : "继续提问" }}</label>
          <textarea :id="'followup-' + id" v-model="followup" maxlength="4000" rows="3" :required="!selectedNews.length"
            :disabled="!canSend" :aria-describedby="'composer-hint-' + id" placeholder="输入你想进一步了解的问题，例如：这件事对供应链有哪些影响？" />
          <p :id="'composer-hint-' + id"><small>{{ composerHint }}</small></p>
          <button type="submit" :disabled="!canSend || (!followup.trim() && !selectedNews.length)">{{ asking ? "正在提交…" : "发送追问" }}</button>
        </form>
        <p v-if="followupError" class="alert" role="alert">{{ followupError }}</p>

      </div>
      <div v-if="tab !== 'chat'" class="card numbers">
        <div>
          <small>已完成子任务</small
          ><b>{{ tasks.length ? completed + " / " + tasks.length : "—" }}</b>
        </div>
        <div>
          <small>工具调用</small><b>{{ data.tools?.total ?? "—" }}</b>
        </div>
        <div>
          <small>{{ data.report_ready ? "最终来源" : "保留候选" }}</small><b>{{
            data.report_ready
              ? (result?.sources.length ?? "—")
              : (data.screening?.keep ?? "—")
          }}</b>
        </div>
        <div>
          <small>提交后耗时</small><b>{{ elapsed }}</b>
        </div>
      </div>
      <div v-if="(active || paused) && tab !== 'chat'" class="card" style="margin-bottom: .8rem">
        <ProgressMeter
          :label="paused ? '调查已暂停' : tasks.length ? '调查子任务完成进度 · ' + (phases[data.plan?.phase ?? 'planning'] ?? '执行中') : data.status === 'queued' ? '等待开始调查' : '正在制定调查计划'"
          :value="completed" :total="tasks.length || undefined" :active="active" />
        <small v-if="active && data.plan?.phase === 'synthesis'">子任务已完成，正在综合证据并生成报告。</small>
      </div>
      <template v-if="tab === 'plan'">
        <div v-if="errors.length" class="card">
          <h3>错误记录</h3>
          <div class="alert" v-for="e in errors" :key="e.occurred_at + e.stage">
            {{ date(e.occurred_at) }} · {{ stageLabel(e.stage) }} · 尝试 {{ e.attempts }} 次
            <ErrorCard :error="e.error" :trace-id="e.trace_id" />
          </div>
        </div>
        <div v-if="data.expired" class="card">
          执行记录已过保留期。{{
            data.report_ready ? "仍可查看最终来源和报告。" : ""
          }}
        </div>
        <template v-else>
          <div class="card">
            <div class="row">
              <h3>调查计划</h3>
              <small v-if="data.plan"
                >重新规划 {{ data.plan.replans }} 次</small
              >
            </div>
            <progress
              v-if="tasks.length"
              :value="completed"
              :max="tasks.length"
              aria-label="已完成子任务"
            />
            <p v-else>
              {{
                data.status === "queued"
                  ? "等待执行者领取任务。"
                  : active
                    ? "等待生成调查计划。"
                    : "没有保存分步计划。"
              }}
            </p>
            <details v-for="(task, i) in tasks" :key="task.id">
              <summary>
                <span :class="['step', task.status]"
                  ><Check v-if="task.status === 'completed'" /><Activity
                    v-else-if="task.status === 'running' && active"
                  /><template v-else>{{ i + 1 }}</template></span
                >
                <span>{{ task.description }}</span><small>{{
                  task.status === "running" && !active
                    ? paused ? "已暂停" : "未完成"
                    : status[task.status]
                }}</small>
              </summary>
              <div class="indent">
                <small
                  >{{ task.id }}
                  {{
                    task.depends_on?.length
                      ? " · 依赖 " + task.depends_on.join("、")
                      : ""
                  }}</small
                >
                <p
                  v-for="condition in task.completion_conditions"
                  :key="condition"
                >
                  完成条件 · {{ condition }}
                </p>
              </div>
            </details>
          </div>
          <div class="card">
            <div class="row">
              <h3>工具调用</h3>
              <small>最新优先 · 含缓存复用</small>
            </div>
            <p v-if="!data.tools?.total">暂无工具调用记录。</p>
            <div class="call" v-for="c in data.tools?.items" :key="c.id">
              <div>
                <b>{{ tools[c.name] || c.name }}</b><small
                  >{{ c.name }} {{ c.task_id ? " · " + c.task_id : "" }}</small
                >
              </div>
              <div>
                <small>{{
                  c.started_at ? date(c.started_at) : "尚未开始"
                }}</small><small>{{
                  c.reused ? "缓存复用" : "尝试 " + c.attempts + " 次"
                }}</small>
              </div>
              <div>
                <span :class="['badge', c.status]">{{
                  !active && ["pending", "running"].includes(c.status)
                    ? paused ? "待继续" : "未完成"
                    : status[c.status]
                }}</span>
              </div>

            </div>
            <Pager
              v-if="data.tools"
              :total="data.tools.total"
              :offset="offset"
              :size="limit"
              @move="refresh"
            />
          </div>
        </template>
        <details class="card">
          <summary>任务标识</summary>
          <small>Run ID</small><code>{{ id }}</code
          ><TraceDetails :trace-id="data.trace_id" />
        </details>
      </template>
      <template v-if="tab === 'sources'">
        <div class="card" v-if="data.screening">
          <h3>候选筛选</h3>
          <div class="counts">
            <span
              v-for="(label, key) in {
                keep: '保留',
                skip: '跳过',
                defer: '待定',
                pending: '待筛',
              }"
              :key="key"
              >{{ label }} <b>{{ data.screening[key] }}</b></span
            >
          </div>
        </div>
        <div class="card" v-if="result">
          <h3>发现与原文引用</h3>
          <p v-if="!result.analysis.findings.length">
            本次没有带文字引用的发现。
          </p>
          <article v-for="(finding, i) in result.analysis.findings" :key="i">
            <b>{{ i + 1 }}. {{ finding.text }}</b>
            <blockquote v-for="(c, j) in finding.citations" :key="j">
              {{ c.quote }}
              <a
                v-if="references.get(c.news_item_id)"
                :href="website(references.get(c.news_item_id)!.url)"
                target="_blank"
                rel="noopener noreferrer"
                >{{ references.get(c.news_item_id)!.title }} <ExternalLink
              /></a>
            </blockquote>
          </article>
        </div>
        <div class="card">
          <h3>{{ result ? "最终来源" : "已保留候选" }}</h3>
          <p v-if="!result">
            {{
              data.expired
                ? "候选追踪已过期。"
                : "保留表示与调查相关，最终引用以报告为准。"
            }}
          </p>
          <p v-if="!(result?.sources ?? data.retained).length">
            暂无可展示的来源。
          </p>
          <div
            v-for="s in result?.sources ?? data.retained"
            :key="s.news_item_id"
            class="source"
          >
            <a :href="website(s.url)" target="_blank" rel="noopener noreferrer"
              >{{ s.title || s.url }} <ExternalLink
            /></a>
            <small>{{ s.url }}</small>
            <span v-if="cited.has(s.news_item_id)" class="badge running"
              >文字引用</span
            >
            <span v-if="samples.has(s.news_item_id)" class="badge success"
              >图表样本</span
            >
          </div>
        </div>
      </template>
      <template v-if="tab === 'report'">
        <div v-if="!data.report_ready" class="card empty">
          <Clock3 />
          <h3>
            {{ active ? "调查结束后可查看报告" : "本次调查没有生成报告" }}
          </h3>
        </div>
        <template v-else>
          <div class="row">
            <h3>调查报告</h3>
            <button @click="download(id, true)"><Download />下载 HTML</button>
          </div>
          <iframe
            title="调查可视化报告"
            :src="'/api' + path + '/report/preview'"
            sandbox="allow-scripts allow-popups allow-popups-to-escape-sandbox"
            referrerpolicy="no-referrer"
          ></iframe>
        </template>
      </template>
    </template>
  </section>
</template>

<style scoped>
.investigation {
  overflow-wrap: anywhere;
}
.conversation textarea {
  display: block;
  width: 100%;
  margin: 8px 0 12px;
  resize: vertical;
}
.dialogue { display: grid; gap: 12px; margin: 20px 0; }
.bubble { max-width: 92%; padding: 14px 18px; border-radius: 14px; }
.bubble p { white-space: pre-wrap; margin: 8px 0; }
.question { justify-self: end; background: #edebff; }
.answer { justify-self: start; background: #f5f6fa; }
.composer { border-top: 1px solid var(--line); padding-top: 20px; margin-top: 20px; }
.latest { display: inline-block; margin: 8px 0; }
.context-info { margin-top: 16px; }
h2 {
  margin: 14px 0 22px;
  font-size: 24px;
}
.numbers {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 14px;
}
.numbers b {
  display: block;
  font-size: 22px;
  font-variant-numeric: tabular-nums;
}
.switcher,
.counts {
  display: flex;
  gap: 12px;
  flex-wrap: wrap;
}
.switcher {
  border-bottom: 1px solid var(--line);
  margin-bottom: 20px;
}
.switcher button {
  border-radius: 0;
  color: var(--muted);
  background: none;
  padding: 12px 9px;
}
.switcher [aria-pressed="true"] {
  color: var(--accent);
  box-shadow: inset 0 -3px;
}
progress {
  margin-top: 12px;
  height: 10px;
}
summary {
  display: flex;
  align-items: center;
  gap: 12px;
  cursor: pointer;
  padding: 12px 0;
}
summary small {
  margin-left: auto;
  flex: none;
}
summary:after {
  content: "+";
  color: var(--accent);
}
details[open] > summary:after {
  content: "−";
}
.step {
  display: grid;
  place-items: center;
  flex: none;
  width: 28px;
  height: 28px;
  border-radius: 50%;
  background: #f0f1f7;
}
.step.completed {
  background: #e2f7ef;
  color: #107755;
}
.step.running {
  background: #edebff;
  color: var(--accent);
}
.indent {
  margin-left: 40px;
}
.call {
  display: grid;
  grid-template-columns: 1.6fr 1fr 0.8fr;
  align-items: center;
  gap: 8px;
}
.call,
.source,
article {
  padding: 16px 0;
  border-bottom: 1px solid var(--line);
}
.call small,
.source small,
blockquote a {
  display: block;
  margin-top: 5px;
}
.fault {
  grid-column: 1/-1;
  color: #ac3636;
}
.counts {
  margin-top: 14px;
  gap: 18px;
}
blockquote {
  margin: 10px 0;
  padding: 12px 16px;
  border-left: 3px solid #b7b1ff;
  background: #f7f8fc;
  font-size: 14px;
}
a svg {
  width: 14px;
}
iframe {
  width: 100%;
  height: 80vh;
  margin-top: 14px;
  border: 1px solid var(--line);
  border-radius: 12px;
  background: white;
}
@media (max-width: 680px) {
  .numbers {
    grid-template-columns: 1fr 1fr;
  }
  .switcher {
    gap: 0;
    justify-content: space-between;
  }
  .switcher button {
    font-size: 13px;
    padding: 10px 4px;
  }
  .switcher svg {
    display: none;
  }
  .call {
    font-size: 13px;
  }
  .call small {
    font-size: 11px;
  }
  .heading button {
    padding: 7px;
  }
  .flex {
    flex-wrap: wrap;
    gap: 7px;
  }
}
</style>
