<script setup lang="ts">
import TraceDetails from "../../shared/TraceDetails.vue";
import ErrorCard from "../../shared/ErrorCard.vue";
import type { PublicError, TaskFailure } from "../../api";
import WorkflowProgress from "../workflow/WorkflowProgress.vue";
import WorkflowErrorMap from "../workflow/WorkflowErrorMap.vue";
import ProgressMeter from "../../shared/ProgressMeter.vue";
import { useWorkflowProgress, type Progress } from "../workflow/workflowProgress";
import { ref, computed, onMounted, onUnmounted } from "vue";
import {
  Plus,
  RefreshCw,
  Download,
  Layers,
  Activity,
  CalendarDays,
  Gauge,
  Bot,
  Inbox,
  ArrowUpRight,
} from "@lucide/vue";
import {
  api,
  loadSettings,
  date,
  settings,
  notify,
  download,
  submit,
  type Page,
} from "../../api";
import NewsPicker from "../../shared/NewsPicker.vue";
import Modal from "../../shared/Modal.vue";
import Pager from "../../shared/Pager.vue";
import BulkSelect from "../../shared/BulkSelect.vue";

type Run = {
  target?: number | null;
  task_title?: string;
  summary: {
    sources?: number;
    filter?: { kept: number; excluded: number; insufficient?: number };
    analyzed?: number;
    reused?: number;
    max_items?: number | null;
    target_shortfall?: number;
    completion_reason?: string;
    collection_stop_reason?: string | null;
    filter_excluded_count?: number;
    processing_error_count?: number;
    failed_source_count?: number;
    progress?: Partial<Progress>;
    diagnostics?: Diagnostics;
  };
  run_id: string;
  task_type: string;
  started_at: string;
  finished_at: string | null;
  status: string;
  trace_id: string;
  error_count: number;
};
type DiagnosticFailure = {
  error?: PublicError;
  stage: string;
  source_id?: string | null;
  trace_id?: string;
  attempts?: number;
};
type Diagnostics = {
  metrics?: { filter_excluded: number; processing_errors: number; failed_sources: number };
  funnel?: {
    sources?: {
      total: number;
      success: number;
      empty: number;
      failed: number;
      skipped: number;
    };
    search?: {
      raw_count_known: number;
      plan_failed: number;
      request_failed: number;
    };
    parse?: { valid: number; skipped: number };
    limit?: {
      max_items: number | null;
      global_dropped: number;
      source_dropped: number;
      balance_dropped?: number;
      stop_reason?: string | null;
    };
    keyword?: { kept: number; excluded: number; failed: number };
    duplicate?: { search: number };
    enrich?: { failed: number };
    store?: { failed: number };
    final?: {
      kept: number;
      excluded: number;
      insufficient: number;
      failed: number;
    };
  };
  failures?: DiagnosticFailure[];
  failure_count?: number;
  not_kept_reasons?: Record<string, number>;
};
type Usage = {
  active: number;
  active_limit: number;
  today: number;
  daily_limit: number;
  requests_per_minute: number;
  resets_at: string;
};
const activeOnly = ref(false);
const usage = ref<Usage>(),
  runs = ref<Page<Run>>(),
  offset = ref(0),
  size = 8;
const props = defineProps<{ initialQuestion?: string; initialRunId?: string }>();
const creating = ref(Boolean(props.initialQuestion)),
  busy = ref(false),
  loading = ref(false),
  deleting = ref(false),
  checkedRuns = ref<string[]>([]),
  selected = ref<Run>();
const mode = ref(props.initialQuestion ? "agent" : settings.value!.effective.default_task_type),
  question = ref(props.initialQuestion || ""),
  investigationScope = ref<"library" | "comprehensive">("comprehensive"),
  model = ref(""),
  maxItems = ref(200),
  selectedTopics = ref<string[]>([]);
const selectedNews = ref<{ id: string; title: string }[]>([]);
const topics = computed(() => settings.value?.effective.keyword.topics ?? []);
const selectedTopicObjects = computed(() =>
  topics.value.filter((t) => selectedTopics.value.includes(t.id)),
);
const selectedTopicName = computed(() =>
  Array.from(new Set(selectedTopicObjects.value.map((t) => t.title)))
    .join("、")
    .slice(0, 100),
);
const keywordCount = (sections: { keywords: string[] }[]) =>
  sections.reduce(
    (n, section) => n + section.keywords.filter(Boolean).length,
    0,
  );
const models = settings.value!.server.llm.providers.flatMap((p) =>
  p.models.map((m) => ({ provider: p.provider, model: m })),
);
const configured = (provider: string, purpose: string) =>
  settings.value?.server.credentials.some(
    (k) => k.provider === provider && k.purpose === purpose,
  );
const provider = computed(() =>
  model.value
    ? models[+model.value].provider
    : settings.value?.server.llm.default_provider,
);
const hasAnalysis = computed(
  () => provider.value && configured(provider.value, "analysis"),
);
const hasSearch = computed(
  () =>
    settings.value?.server.llm.search.enabled &&
    configured(settings.value.server.llm.search.provider, "search"),
);
const executable = computed(
  () =>
    settings.value?.sources.filter(
      (s) =>
        s.enabled && s.authorized && s.available !== false && !s.unavailable_reason,
    ) ?? [],
);
const chosen = computed(() =>
  executable.value.filter((s) =>
    settings.value?.effective.source_ids.includes(s.id),
  ),
);
const unavailable = computed(() => {
  const available = new Set(executable.value.map((s) => s.id));
  return (
    settings.value?.effective.source_ids.filter((id) => !available.has(id))
      .length ?? 0
  );
});
const limited = computed(
  () =>
    usage.value &&
    (usage.value.active >= usage.value.active_limit ||
      usage.value.today >= usage.value.daily_limit),
);
const blocked = computed(
  () =>
    busy.value ||
    limited.value ||
    (mode.value === "agent"
      ? (!question.value.trim() && !selectedNews.value.length) || !hasAnalysis.value
      : !chosen.value.length || !selectedTopicObjects.value.length),
);
async function newTask() {
  if (busy.value) return;
  busy.value = true;
  try {
    await loadSettings();
    selectedTopics.value = [];
    maxItems.value = 200;
    creating.value = true;
  } finally {
    busy.value = false;
  }
}
const errors = ref<TaskFailure[]>([]);
const errorTotal = ref(0);
const errorOffset = ref(0);
const errorPageSize = 100;
const states: Record<string, string> = {
  queued: "排队中",
  running: "执行中",
  paused: "已暂停",
  success: "已完成",
  partial: "部分完成",
  failed: "失败",
  cancelled: "已取消",
};
const stageLabels: Record<string, string> = {
  search: "搜索条件生成",
  fetch: "搜索请求 / 命令执行",
  parse: "数据解析",
  content: "正文获取",
  filter: "关键词相关性筛选",
  enrich: "AI 补全",
  statistics: "统计汇总",
  store: "数据库写入",
  run: "任务运行",
};
const stageLabel = (stage: string) => stageLabels[stage] ?? stage;
const sourceLabel = (id: string) => settings.value?.sources.find(source => source.id === id)?.name || id;
const sourceNames = computed(() => Object.fromEntries((settings.value?.sources || []).map(s => [s.id, s.name])));
const metrics = computed(() => {
  const u = usage.value;
  return u
    ? [
        {
          title: "排队及执行中",
          value: u.active,
          max: u.active_limit,
          icon: Activity,
          note:
            "剩余 " + Math.max(0, u.active_limit - u.active) + " 个并发名额",
        },
        {
          title: "今日新任务",
          value: u.today,
          max: u.daily_limit,
          icon: CalendarDays,
          note: date(u.resets_at) + " 重置",
        },
        {
          title: "每分钟请求上限",
          value: u.requests_per_minute,
          max: 0,
          icon: Gauge,
          note: "同一账户多设备共享",
        },
      ]
    : [];
});
async function refresh(start = offset.value) {
  if (loading.value) return;
  loading.value = true;
  try {
    const [u, list] = await Promise.all([
      api<Usage>("/me/usage"),
      api<Page<Run>>(
        "/runs?limit=" +
          size +
          "&offset=" +
          start +
          "&active_only=" +
          activeOnly.value,
      ),
    ]);
    usage.value = u;
    runs.value = list;
    const selectedId = selected.value?.run_id;
    if (selectedId) {
      const selectedErrorOffset = errorOffset.value;
      const [latest, failures] = await Promise.all([
        api<Run>("/runs/" + selectedId),
        api<Page<(typeof errors.value)[number]>>("/runs/" + selectedId + "/errors?limit=100&offset=" + selectedErrorOffset),
      ]);
      if (selected.value?.run_id === selectedId) {
        selected.value = latest;
        if (errorOffset.value === selectedErrorOffset) {
          errors.value = failures.items;
          errorTotal.value = failures.total;
        }
      }
    }
    offset.value = start;
    const visible = new Set(list.items.map((item) => item.run_id));
    checkedRuns.value = checkedRuns.value.filter((id) => visible.has(id));
  } finally {
    loading.value = false;
  }
}
async function toggleActive() {
  if (loading.value) return;
  activeOnly.value = !activeOnly.value;
  await refresh(0);
}
async function create() {
  if (blocked.value) return;
  busy.value = true;
  try {
    const body =
      mode.value === "workflow"
        ? {
            task_type: "workflow",
            keyword: {
              name: selectedTopicName.value,
              topics: JSON.parse(JSON.stringify(selectedTopicObjects.value)),
              include: [],
              exclude: settings.value!.effective.keyword.exclude,
            },
            max_items: maxItems.value,
          }
        : {
            task_type: "agent",
            investigation_scope: investigationScope.value,
            question: question.value.trim() || "请梳理所选事件的经过、关键事实与争议，并给出证据来源。",
            selected_news_ids: selectedNews.value.map(item => item.id),
            ...(model.value
              ? {
                  analysis_provider: models[+model.value].provider,
                  analysis_model: models[+model.value].model,
                }
              : {}),
          };
    const created = await submit("/runs", body);
    creating.value = false;
    question.value = "";
    selectedNews.value = [];
    notify("任务已提交");
    if (body.task_type === "agent") {
      location.hash = "investigation/" + created.run_id;
      return;
    }
    await refresh(0);
  } finally {
    busy.value = false;
  }
}
function openInvestigation(run: Run) {
  location.hash = "investigation/" + run.run_id;
}
async function inspect(run: Run) {
  const page = await api<Page<(typeof errors.value)[number]>>(
      "/runs/" + run.run_id + "/errors?limit=100",
    );
  errors.value = page.items;
  errorTotal.value = page.total;
  errorOffset.value = 0;
  selected.value = run;
}
async function changeErrorPage(start: number) {
  const id = selected.value?.run_id;
  if (!id) return;
  const page = await api<Page<TaskFailure>>("/runs/" + id + "/errors?limit=100&offset=" + start);
  if (selected.value?.run_id !== id) return;
  errors.value = page.items;
  errorTotal.value = page.total;
  errorOffset.value = start;
}
const changingRuns = ref(new Set<string>());
async function change(run: Run, action: "pause" | "resume" | "cancel") {
  if (changingRuns.value.has(run.run_id)) return;
  if (action === "cancel" && !confirm("确认取消这项任务？")) return;
  changingRuns.value.add(run.run_id);
  try {
    await api("/runs/" + run.run_id + "/" + action, "POST");
    const messages = { pause: "任务已暂停", resume: "任务已重新排队", cancel: "任务已取消" };
    notify(messages[action]);
    await refresh();
  } finally {
    changingRuns.value.delete(run.run_id);
  }
}
async function removeRuns(ids: string[], message: string) {
  if (!ids.length || deleting.value) return;
  deleting.value = true;
  try {
    if (ids.length === 1) await api("/runs/" + ids[0], "DELETE");
    else await api("/runs/delete", "POST", { run_ids: ids });
    if (selected.value && ids.includes(selected.value.run_id))
      selected.value = undefined;
    checkedRuns.value = checkedRuns.value.filter((id) => !ids.includes(id));
    notify(message);
    await refresh();
  } catch (error) {
    notify(
      error instanceof Error ? error.message : "删除失败，请稍后重试",
      true,
    );
  } finally {
    deleting.value = false;
  }
}
function confirmDelete(run: Run) {
  const active = ["queued", "running", "paused"].includes(run.status);
  const prompt = active
    ? "该任务尚未结束，删除前会先取消并撤销执行权。确认删除？\n\n将清理任务、错误记录和检查点；已入库资讯、事件和报告会保留。"
    : "确认删除这项任务？\n\n将清理任务、错误记录和检查点；已入库资讯、事件和报告会保留。";
  if (!window.confirm(prompt)) return;
  void removeRuns([run.run_id], "任务已删除");
}
function deleteSelected() {
  const ids = [...checkedRuns.value];
  if (!ids.length) return;
  if (
    !window.confirm(
      `确认删除选中的 ${ids.length} 项任务？\n\n尚未结束的任务会先取消并撤销执行权；已入库资讯、事件和报告会保留。`,
    )
  )
    return;
  void removeRuns(ids, `已删除 ${ids.length} 项任务`);
}
const live = useWorkflowProgress(() => refresh());
function progressFor(run: Run): Record<string, Progress> {
  return { [run.run_id]: live.value[run.run_id] ?? {
    ...run.summary.progress,
    status: run.status,
    stored: run.summary.filter?.kept ?? 0,
    target: run.target ?? run.summary.max_items,
    started_at: run.started_at,
  } };
}
let timer: number;
onMounted(async () => {
  timer = window.setInterval(() => {
    if (
      !document.hidden &&
      (usage.value?.active || (activeOnly.value && runs.value?.total)) &&
      !selected.value &&
      !creating.value
    )
      refresh().catch(() => clearInterval(timer));
  }, 15000);
  await refresh();
  if (props.initialRunId) await inspect(await api<Run>("/runs/" + props.initialRunId));
});
onUnmounted(() => clearInterval(timer));
</script>

<template>
  <div class="row heading">
    <h2>工作台</h2>
    <button id="new" @click="newTask" :disabled="busy"><Plus />新建任务</button>
  </div>
  <WorkflowProgress :active="live" />
  <div class="metrics">
    <article class="card" v-for="(m, i) in metrics" :key="m.title">
      <div class="row">
        <span>{{ m.title }}</span><component :is="m.icon" />
      </div>
      <div class="row">
        <b
          >{{ m.value }} <em>{{ m.max ? "/ " + m.max : "次" }}</em></b
        >
        <svg v-if="m.max" class="ring" viewBox="0 0 40 40" aria-hidden="true">
          <circle cx="20" cy="20" r="16" />
          <circle
            cx="20"
            cy="20"
            r="16"
            pathLength="100"
            :stroke-dasharray="Math.min(100, (100 * m.value) / m.max) + ' 100'"
          />
        </svg>
      </div>
      <small>{{ m.note }}</small>
      <button
        v-if="i === 0"
        class="link"
        :disabled="loading"
        :aria-pressed="activeOnly"
        @click="toggleActive"
      >
        {{ activeOnly ? "显示全部任务" : "查看进行中任务" }} →
      </button>
    </article>
  </div>
  <div class="card">
    <div class="row">
      <h3>
        {{ activeOnly ? "排队、执行中及已暂停" : "任务记录" }}
        <em>{{ runs?.total }}</em>
      </h3>
      <div class="task-tools">
        <BulkSelect
          scope="本页任务"
          :items="(runs?.items ?? []).map((run) => run.run_id)"
          :selected="checkedRuns"
          :busy="deleting"
          @change="checkedRuns = $event"
        />
        <button
          class="soft danger"
          :disabled="deleting || !checkedRuns.length"
          @click="deleteSelected"
        >
          删除选中（{{ checkedRuns.length }}）
        </button>
        <button id="reload" class="soft" :disabled="loading" @click="refresh()">
          <RefreshCw />刷新
        </button>
      </div>
    </div>
    <div id="runs">
      <div v-if="!runs" class="empty">读取中…</div>
      <div v-else-if="!runs.total && activeOnly" class="empty">
        当前没有排队、执行中或已暂停的任务。<button class="link" @click="toggleActive">
          查看全部
        </button>
      </div>
      <div v-else-if="!runs.total" class="empty">
        <Inbox />
        <h3>还没有任务</h3>
        <p>输入一个调查问题，或选择资讯来源开始采集。</p>
        <button class="soft" @click="newTask" :disabled="busy">
          创建首个任务 <ArrowUpRight />
        </button>
      </div>
      <div v-for="run in runs?.items" :key="run.run_id" class="item run">
        <div class="run-name-cell">
          <input
            type="checkbox"
            class="run-check"
            :value="run.run_id"
            v-model="checkedRuns"
            :disabled="deleting"
            :aria-label="'选择任务 ' + run.run_id"
          />
          <button
            class="name"
            @click="
              run.task_type === 'agent' ? openInvestigation(run) : inspect(run)
            "
          >
            <component
              :is="
                run.task_type === 'agent' ? Bot : Layers
              "
            /><span
              >{{
                run.task_type === "agent"
                    ? "Agent 调查"
                    : "Workflow 采集"
              }}<small class="task-name" :title="run.task_title || run.run_id">{{
                run.task_title ||
                (run.summary.filter
                  ? "保留 " + run.summary.filter.kept + " 条资讯"
                  : run.run_id.slice(0, 8))
              }}</small></span
            >
          </button>
        </div>
        <time>{{ date(run.started_at) }}</time><b
          :class="['badge', run.status]"
          >{{ states[run.status] }}</b
        >
        <div class="actions">
          <button v-if="run.error_count" class="link" @click="inspect(run)">错误记录 {{ run.error_count }} 条</button>
          <button
            v-if="['success', 'partial'].includes(run.status)"
            class="link"
            @click="download(run.run_id, true)"
          >
            <Download />{{ "报告" }}</button
          ><a
            v-if="run.task_type === 'agent'"
            :href="'#investigation/' + run.run_id + '/chat'"
            >Agent 对话</a
          ><a
            v-if="run.task_type === 'agent'"
            :href="'#investigation/' + run.run_id"
            >调查详情</a
          >
          <button v-else class="link" @click="inspect(run)">详情</button>
          <button
            v-if="['queued', 'running', 'paused'].includes(run.status)"
            class="link"
            :disabled="changingRuns.has(run.run_id)"
            @click="change(run, run.status === 'paused' ? 'resume' : 'pause')"
          >{{ run.status === 'paused' ? "继续" : "暂停" }}</button>
          <button
            class="link danger"
            :disabled="deleting"
            @click="confirmDelete(run)"
          >
            删除
          </button>
        </div>
        <WorkflowProgress v-if="run.task_type === 'workflow' && ['queued', 'running', 'paused'].includes(run.status)"
          :active="progressFor(run)" compact />
        <ProgressMeter v-else-if="run.task_type === 'agent' && ['queued', 'running'].includes(run.status)"
          :label="run.status === 'queued' ? '等待开始调查' : 'Agent 正在调查，可打开详情查看当前阶段'"
          :active="true" style="grid-column: 1 / -1; width: 100%" />
      </div>
    </div>
    <Pager
      v-if="runs"
      :total="runs.total"
      :size="size"
      :offset="offset"
      @move="refresh"
    />
  </div>
  <Modal v-if="creating" title="新建任务" @close="creating = false">
    <form id="task" @submit.prevent="create">
      <div class="modes" role="group" aria-label="选择任务类型">
        <button
          type="button"
          :aria-pressed="mode === 'agent'"
          @click="mode = 'agent'"
        >
          <Bot />Agent 调查<small>围绕一个问题找证据并生成报告</small>
        </button>
        <button
          type="button"
          :aria-pressed="mode === 'workflow'"
          @click="mode = 'workflow'"
        >
          <Layers />Workflow 采集<small>按已保存的主题和来源筛选入库</small>
        </button>
      </div>
      <template v-if="mode === 'agent'">
        <NewsPicker v-model="selectedNews" :disabled="busy" />
        <label>调查范围<select v-model="investigationScope">
          <option value="library">仅资讯库</option>
          <option value="comprehensive">综合调查</option>
        </select></label>
        <label
          >分析模型<select id="model" v-model="model">
            <option value="">
              默认模型 · {{ settings?.server.llm.default_provider }}
            </option>
            <option v-for="(m, i) in models" :key="i" :value="String(i)">
              {{ m.provider }} / {{ m.model
              }}{{ configured(m.provider, "analysis") ? "" : " · 未配密钥" }}
            </option>
          </select></label
        >
        <label
          >{{ selectedNews.length ? "想了解这些事件的什么？（可选）" : "直接提问" }}<textarea
            id="question"
            :required="!selectedNews.length"
            rows="5"
            maxlength="4000"
            v-model="question"
            placeholder="例如，过去一周有哪些关于固态电池量产的新进展？请区分企业公告和媒体推测。"
            @keydown.ctrl.enter.prevent="create"
            @keydown.meta.enter.prevent="create"
          ></textarea>
        </label>
        <small>{{ question.length }} / 4000 · Ctrl + Enter 提交</small>
        <p v-if="!hasAnalysis" class="alert">
          请先配置
          <a href="#keys">{{ provider }} 分析密钥</a>，或切换到已配置的模型。
        </p>
        <p v-else>
          {{ investigationScope === "library" ? "仅使用资讯库和已有缓存，不调用外部采集。" : "AI 根据调查目标自主选择检索、采集和正文读取工具。" }}{{
            investigationScope === "library" ? "" : hasSearch
              ? "全网搜索已配置。"
              : "全网搜索未启用，可使用已授权的其他来源。"
          }}
        </p>
      </template>
      <template v-else>
        <div class="row">
          <strong>{{ chosen.length }} 个可用采集来源</strong
          ><a href="#workflow/sources" @click="creating = false">管理采集来源 →</a>
        </div>
        <p v-if="chosen.length">
          使用 Workflow 设置中已保存的来源，无需重复勾选。
        </p>
        <p v-else class="alert">
          尚无可用来源，请到<a href="#workflow/sources" @click="creating = false">Workflow 采集来源</a>选择并保存。
        </p>
        <p v-if="unavailable">
          {{ unavailable }} 个已选来源暂不可用，本次自动跳过。
        </p>
        <div v-if="!topics.length" class="alert">
          尚未配置 Workflow 主题。请先到
          <a href="#workflow/rules" @click="creating = false">Workflow 主题与关键词</a>
          创建主题、小标题和关键词，再回来选择本次要执行的主题。
        </div>
        <template v-else>
          <div class="topic-head">
            <strong>选择本次执行的主题 · 可多选</strong>
            <a href="#workflow/rules" @click="creating = false">管理主题 →</a>
          </div>
          <div
            class="topic-picker"
            role="group"
            aria-label="选择 Workflow 主题"
          >
            <label
              v-for="t in topics"
              :key="t.id"
              class="topic-option"
              :class="{ selected: selectedTopics.includes(t.id) }"
            >
              <input
                type="checkbox"
                :value="t.id"
                v-model="selectedTopics"
                :disabled="busy"
              />
              <span>
                <b>{{ t.title }}</b>
                <small
                  >{{ t.sections.length }} 个小标题 ·
                  {{ keywordCount(t.sections) }} 个关键词</small
                >
                <span class="topic-sections">{{
                  t.sections.map((s) => s.title).join("、")
                }}</span>
              </span>
            </label>
          </div>
          <p>
            仅采集与所选主题匹配的资讯，去重后保存。来源异常会单独显示，其他来源继续采集。
          </p>
        </template>
        <label
          >有效收录目标
          <select id="maxItems" v-model.number="maxItems">
            <option v-for="n in [50, 100, 200, 500, 1000]" :key="n" :value="n">
              {{ n }} 条
            </option>
          </select>
          <small
            >按去重后成功入库的资讯计数；达到目标后停止采集，来源耗尽时显示不足数量。</small
          >
        </label>
      </template>
      <p v-if="limited" class="alert">已达到并发或今日额度上限，请稍后再试。</p>
      <button :disabled="blocked">
        {{ busy ? "提交中…" : mode === "agent" ? "开始调查" : "开始采集" }}
      </button>
    </form>
  </Modal>
  <Modal v-if="selected" title="任务详情" @close="selected = undefined">
    <p>{{ states[selected.status] }} · 创建 {{ date(selected.started_at) }}<template v-if="selected.finished_at"> · 结束 {{ date(selected.finished_at) }}</template></p>
    <WorkflowProgress v-if="selected.task_type === 'workflow' && ['queued', 'running', 'paused'].includes(selected.status)"
      :active="progressFor(selected)" />
    <WorkflowErrorMap v-if="selected.task_type === 'workflow' && !selected.summary.diagnostics && !['queued', 'running', 'paused'].includes(selected.status)"
      :key="selected.run_id" :failures="errors" :source-names="sourceNames" historical />
    <div v-if="selected.summary.filter" class="card">
      <strong>保留 {{ selected.summary.filter.kept }} 条资讯</strong>
      <p class="metrics-line">
        <span>筛选淘汰 <b>{{ selected.summary.filter_excluded_count ?? ((selected.summary.filter.excluded ?? 0) + (selected.summary.filter.insufficient ?? 0)) }}</b> 条</span>
        <span>处理异常 <b>{{ selected.summary.processing_error_count ?? 0 }}</b></span>
        <span>整源失败 <b>{{ selected.summary.failed_source_count ?? selected.summary.diagnostics?.funnel?.sources?.failed ?? 0 }}</b> 个来源</span>
      </p>
      <p v-if="selected.summary.max_items">目标 {{ selected.summary.max_items }} 条通过筛选且 URL 去重的资讯。</p>
      <p v-if="selected.summary.target_shortfall" class="alert">本次距目标还差 {{ selected.summary.target_shortfall }} 条；{{
        selected.summary.completion_reason === "errors_limited"
          ? "部分来源或处理失败，请查看错误详情。"
          : "可用来源已处理完，具体未保留原因见下方汇总。"
      }}</p>
      <p v-else-if="selected.summary.filter.kept === 0">本次没有资讯完成筛选并入库，请查看“未保留原因汇总”和错误详情。</p>
      <br />
      <a :href="'#news/run/' + selected.run_id">查看本次任务的分类资讯 →</a>
    </div>
    <div v-if="selected.summary.diagnostics" class="card diagnostics">
      <WorkflowErrorMap v-if="selected.task_type === 'workflow'" :key="selected.run_id"
        :failures="selected.summary.diagnostics.failures || []" :source-names="sourceNames" />
      <h4>采集诊断 · 分阶段结果</h4>
      <dl v-if="selected.summary.diagnostics.funnel" class="diag-grid">
        <template v-if="selected.summary.diagnostics.funnel.sources">
          <dt>来源状态</dt>
          <dd>
            成功 {{ selected.summary.diagnostics.funnel.sources.success }} ·
            无数据 {{ selected.summary.diagnostics.funnel.sources.empty }} ·
            整源失败
            {{ selected.summary.diagnostics.funnel.sources.failed }}
            <template v-if="selected.summary.diagnostics.funnel.sources.skipped"
              >· 未执行
              {{
                selected.summary.diagnostics.funnel.sources.skipped
              }}</template
            >
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.limit">
          <dt>采集上限</dt>
          <dd>
            任务上限
            {{ selected.summary.diagnostics.funnel.limit.max_items ?? "不限" }}
            · 全局截断
            {{ selected.summary.diagnostics.funnel.limit.global_dropped }} ·
            来源截断
            {{ selected.summary.diagnostics.funnel.limit.source_dropped }}
            <template v-if="selected.summary.diagnostics.funnel.limit.balance_dropped"
              >· 公平配额截断
              {{ selected.summary.diagnostics.funnel.limit.balance_dropped }}</template
            >
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.keyword">
          <dt>关键词相关性筛选</dt>
          <dd>
            保留 {{ selected.summary.diagnostics.funnel.keyword.kept }} · 筛选淘汰
            {{ selected.summary.diagnostics.funnel.keyword.excluded }} · 处理异常
            {{ selected.summary.diagnostics.funnel.keyword.failed }}
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.duplicate">
          <dt>URL 去重</dt>
          <dd>
            搜索重复
            {{ selected.summary.diagnostics.funnel.duplicate.search }}
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.enrich">
          <dt>AI 补全</dt>
          <dd>
            失败 {{ selected.summary.diagnostics.funnel.enrich.failed }} 条
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.store">
          <dt>数据库写入</dt>
          <dd>
            失败 {{ selected.summary.diagnostics.funnel.store.failed }} 次
          </dd>
        </template>
      </dl>
      <details
        v-if="selected.summary.diagnostics.failures?.length"
        class="diag-failures"
      >
        <summary>
          具体失败分类 · {{ selected.summary.diagnostics.failures.length }} 项
        </summary>
        <div
          v-for="(f, i) in selected.summary.diagnostics.failures"
          :key="i"
          class="diag-failure"
        >
          <b>
            {{ stageLabel(f.stage) }}
            <template v-if="f.source_id"> · {{ sourceLabel(f.source_id) }}</template>
          </b>
          <span>尝试 {{ f.attempts }} 次</span>
          <ErrorCard :error="f.error" :trace-id="f.trace_id" />
        </div>
      </details>
      <details
        v-if="
          selected.summary.diagnostics.not_kept_reasons &&
          Object.keys(selected.summary.diagnostics.not_kept_reasons).length
        "
      >
        <summary>未保留原因汇总</summary>
        <div
          v-for="(n, reason) in selected.summary.diagnostics.not_kept_reasons"
          :key="reason"
          class="diag-reason"
        >
          <span>{{ reason }}</span><b>{{ n }}</b>
        </div>
      </details>
    </div>
    <iframe
      v-if="
        selected.task_type === 'workflow' &&
        ['success', 'partial'].includes(selected.status)
      "
      title="Workflow 报告"
      class="workflow-preview"
      sandbox="allow-popups allow-popups-to-escape-sandbox"
      referrerpolicy="no-referrer"
      :src="'/api/runs/' + selected.run_id + '/report/preview'"
    ></iframe>
    <small>任务 ID</small><code>{{ selected.run_id }}</code>
    <TraceDetails :trace-id="selected.trace_id" />
    <details v-if="errorTotal || errors.length">
    <summary>完整错误记录（含恢复前历史） · {{ errorTotal }} 条</summary>
    <div v-for="e in errors" :key="e.occurred_at + e.stage" class="alert">
      {{ date(e.occurred_at) }} · {{ stageLabel(e.stage) }} · 尝试 {{ e.attempts }} 次
      <span v-if="e.source_id"> · {{ sourceLabel(e.source_id) }}</span>
      <ErrorCard :error="e.error" :trace-id="e.trace_id" />
    </div>
    <Pager :total="errorTotal" :offset="errorOffset" :size="errorPageSize" @move="changeErrorPage" />
    </details>
    <button
      v-if="['queued', 'running'].includes(selected.status)"
      :disabled="changingRuns.has(selected.run_id)"
      @click="change(selected, 'pause')"
    >
      暂停任务
    </button>
    <button
      v-if="['queued', 'running', 'paused'].includes(selected.status)"
      class="danger"
      :disabled="changingRuns.has(selected.run_id)"
      @click="change(selected, 'cancel')"
    >
      取消任务
    </button>
    <button
      v-if="['paused', 'failed'].includes(selected.status)"
      :disabled="changingRuns.has(selected.run_id)"
      @click="change(selected, 'resume')"
    >
      {{ selected.status === 'paused' ? "继续任务" : "恢复任务" }}
    </button>
  </Modal>
</template>
<style scoped>
.task-tools {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}
.run-name-cell {
  display: flex;
  align-items: center;
  gap: 9px;
  min-width: 0;
}
.run-name-cell .name {
  min-width: 0;
  flex: 1;
}
.run-check {
  width: 16px;
  height: 16px;
  flex: none;
  accent-color: var(--accent);
}
.danger {
  color: #b42318;
}
.modes {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 12px;
}
.modes button {
  display: grid;
  grid-template-columns: auto 1fr;
  white-space: normal;
  text-align: left;
  justify-items: start;
  background: #f5f6fa;
  border: 1px solid #dae0ed;
  color: inherit;
  padding: 16px;
  line-height: 1.5;
}
.modes button[aria-pressed="true"] {
  border-color: var(--accent);
  color: var(--accent);
  background: #f0efff;
}
.modes small {
  grid-column: 1/-1;
  font-weight: 400;
}
.task-name {
  max-width: 220px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  display: block;
}
.topic-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 12px;
  margin: 16px 0 8px;
}
.topic-picker {
  display: grid;
  gap: 8px;
  max-height: 280px;
  overflow: auto;
  padding: 2px;
}
.topic-option {
  display: flex;
  align-items: flex-start;
  gap: 10px;
  border: 1px solid #dce3f0;
  border-radius: 10px;
  padding: 11px 12px;
  background: #fafbff;
  cursor: pointer;
  margin: 0;
}
.topic-option.selected {
  border-color: var(--accent);
  background: #f0efff;
}
.topic-option input {
  width: 17px;
  height: 17px;
  flex: none;
  margin: 3px 0 0;
  accent-color: var(--accent);
}
.topic-option > span {
  display: grid;
  gap: 2px;
  min-width: 0;
}
.topic-option small {
  margin: 0;
}
.topic-sections {
  color: #525a70;
  font-size: 13px;
  overflow-wrap: anywhere;
}
.diagnostics {
  margin: 14px 0;
}
.diagnostics h4 {
  margin: 0 0 8px;
  font-size: 15px;
}
.diag-grid {
  display: grid;
  grid-template-columns: auto minmax(0, 1fr);
  gap: 5px 12px;
  margin: 0;
  font-size: 13px;
}
.diag-grid dt {
  color: var(--muted);
}
.diag-grid dd {
  margin: 0;
}
.diag-failures {
  margin-top: 10px;
}
.diag-failure {
  border-top: 1px solid var(--line);
  padding: 8px 0;
  font-size: 13px;
}
.diag-failure b {
  margin-right: 8px;
}
.diag-failure span {
  color: var(--muted);
}
.diag-failure p {
  margin: 3px 0 0;
  font-size: 13px;
}
.diag-reason {
  display: flex;
  justify-content: space-between;
  gap: 10px;
  font-size: 13px;
  padding: 5px 0;
  border-top: 1px solid var(--line);
}
summary {
  cursor: pointer;
}
@media (max-width: 520px) {
  .modes {
    grid-template-columns: 1fr;
  }
}
.metrics-line { display: flex; flex-wrap: wrap; gap: .4rem 1rem; margin: .35rem 0; }
</style>
