<script setup lang="ts">
import WorkflowProgress from "./WorkflowProgress.vue";
import { useWorkflowProgress } from "./workflowProgress";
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
  Orbit,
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
} from "./api";
import Modal from "./Modal.vue";
import Pager from "./Pager.vue";
import BulkSelect from "./BulkSelect.vue";

type Run = {
  task_title?: string;
  summary: {
    sources?: number;
    filter?: { kept: number; excluded: number };
    analyzed?: number;
    reused?: number;
    max_items?: number | null;
    diagnostics?: Diagnostics;
  };
  run_id: string;
  event_id: string | null;
  task_type: string;
  started_at: string;
  status: string;
  trace_id: string;
  error_count: number;
};
type DiagnosticFailure = {
  stage: string;
  source_id?: string | null;
  error_type: string;
  reason: string;
  attempts?: number;
  http_status?: number | null;
};
type Diagnostics = {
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
    };
    keyword?: { kept: number; excluded: number; failed: number };
    duplicate?: { search: number; semantic: number };
    content?: { missing: number; failed: number };
    semantic?: {
      considered: number;
      kept: number;
      below_threshold: number;
      duplicate: number;
      excluded_by_keyword: number;
      missing_body: number;
    };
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
const creating = ref(false),
  busy = ref(false),
  loading = ref(false),
  selected = ref<Run>();
const mode = ref(settings.value!.effective.default_task_type),
  question = ref(""),
  model = ref(""),
  maxItems = ref(200),
  selectedTopics = ref<string[]>([]);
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
const runSources = ref<string[]>([]);
const sourceSearch = ref("");
const executable = computed(
  () =>
    settings.value?.sources.filter(
      (s) =>
        s.enabled && s.authorized && s.available !== false && !s.unavailable_reason,
    ) ?? [],
);
const shownSources = computed(() =>
  executable.value.filter((s) =>
    s.name.toLowerCase().includes(sourceSearch.value.trim().toLowerCase()),
  ),
);
const chosen = computed(() =>
  executable.value.filter((s) => runSources.value.includes(s.id)),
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
      ? !question.value.trim() || !hasAnalysis.value
      : !chosen.value.length || !selectedTopicObjects.value.length),
);
async function newTask() {
  if (busy.value) return;
  busy.value = true;
  try {
    await loadSettings();
    selectedTopics.value = [];
    sourceSearch.value = "";
    runSources.value = executable.value
      .filter((s) => settings.value?.effective.source_ids.includes(s.id))
      .map((s) => s.id);
    maxItems.value = 200;
    creating.value = true;
  } finally {
    busy.value = false;
  }
}
const errors = ref<
  { stage: string; error_type: string; reason: string; occurred_at: string }[]
>([]);
const states: Record<string, string> = {
  queued: "排队中",
  running: "执行中",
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
  filter: "关键词筛选",
  semantic: "语义筛选",
  enrich: "AI 补全",
  statistics: "统计汇总",
  store: "数据库写入",
  run: "任务运行",
};
const stageLabel = (stage: string) => stageLabels[stage] ?? stage;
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
    offset.value = start;
  } finally {
    loading.value = false;
  }
}
async function toggleActive() {
  if (loading.value) return;
  activeOnly.value = !activeOnly.value;
  await refresh(0);
}
async function track(id: string) {
  const event = await api<{ event_id: string }>("/events", "POST", {
    investigation_id: id,
  });
  location.hash = "events/" + event.event_id;
}
async function create() {
  if (blocked.value) return;
  busy.value = true;
  try {
    const body =
      mode.value === "workflow"
        ? {
            task_type: "workflow",
            source_ids: chosen.value.map((s) => s.id),
            keyword: {
              name: selectedTopicName.value,
              threshold: settings.value!.effective.keyword.threshold,
              topics: JSON.parse(JSON.stringify(selectedTopicObjects.value)),
              include: [],
              exclude: settings.value!.effective.keyword.exclude,
            },
            max_items: maxItems.value,
          }
        : {
            task_type: "agent",
            question: question.value.trim(),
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
  errors.value = (
    await api<Page<(typeof errors.value)[number]>>(
      "/runs/" + run.run_id + "/errors",
    )
  ).items;
  selected.value = run;
}
async function change(run: Run, action: "resume" | "cancel") {
  if (action === "cancel" && !confirm("确认取消这项任务？")) return;
  await api("/runs/" + run.run_id + "/" + action, "POST");
  selected.value = undefined;
  await refresh();
}
const live = useWorkflowProgress(() => refresh());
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
        {{ activeOnly ? "排队及执行中" : "任务记录" }}
        <em>{{ runs?.total }}</em>
      </h3>
      <button id="reload" class="soft" :disabled="loading" @click="refresh()">
        <RefreshCw />刷新
      </button>
    </div>
    <div id="runs">
      <div v-if="!runs" class="empty">读取中…</div>
      <div v-else-if="!runs.total && activeOnly" class="empty">
        当前没有进行中的任务。<button class="link" @click="toggleActive">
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
        <button
          class="name"
          @click="
            run.task_type === 'agent' ? openInvestigation(run) : inspect(run)
          "
        >
          <component
            :is="
              run.event_id ? Orbit : run.task_type === 'agent' ? Bot : Layers
            "
          /><span
            >{{
              run.event_id
                ? "事件刷新"
                : run.task_type === "agent"
                  ? "Agent 调查"
                  : "Workflow 采集"
            }}<small class="task-name" :title="run.task_title || run.run_id">{{
              run.task_title ||
              (run.summary.filter
                ? "保留 " + run.summary.filter.kept + " 条资讯"
                : run.event_id && run.summary.analyzed !== undefined
                  ? "新增分析 " + run.summary.analyzed + " 条"
                  : run.run_id.slice(0, 8))
            }}</small></span
          >
        </button>
        <time>{{ date(run.started_at) }}</time><b
          :class="['badge', run.status]"
          >{{ states[run.status] }}</b
        >
        <div class="actions">
          <a v-if="run.event_id" :href="'#events/' + run.event_id">查看事件</a
          ><button
            v-if="['success', 'partial'].includes(run.status)"
            class="link"
            @click="download(run.run_id, true)"
          >
            <Download />{{ "报告" }}</button
          ><a
            v-if="run.task_type === 'agent'"
            :href="'#investigation/' + run.run_id"
            >调查详情</a
          >
          <button v-else class="link" @click="inspect(run)">详情</button>
          <button
            class="link"
            v-if="
              !run.event_id &&
              run.task_type === 'agent' &&
              ['success', 'partial'].includes(run.status)
            "
            @click="track(run.run_id)"
          >
            持续追踪
          </button>
        </div>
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
          <Layers />Workflow 采集<small>拉取选定来源，按关键词筛选入库</small>
        </button>
      </div>
      <template v-if="mode === 'agent'">
        <label
          >分析服务商 / 模型<select id="model" v-model="model">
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
          >调查问题<textarea
            id="question"
            required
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
          调查可使用全部已授权来源。{{
            hasSearch
              ? "全网搜索已配置。"
              : "全网搜索未启用，可使用已授权的其他来源。"
          }}
        </p>
      </template>
      <template v-else>
        <div class="row">
          <strong>本次采集 · {{ chosen.length }} 个来源</strong
          ><a href="#sources">管理信息源 →</a>
        </div>
        <template v-if="executable.length">
          <div class="topic-head">
            <input
              type="search"
              aria-label="搜索本次来源"
              placeholder="搜索本次来源"
              v-model="sourceSearch"
            />
            <BulkSelect
              scope="本次显示的来源"
              :items="shownSources.map((s) => s.id)"
              :selected="runSources"
              :busy="busy"
              @change="runSources = $event"
            />
          </div>
          <div class="topic-picker source-picker">
            <label
              v-for="s in shownSources"
              :key="s.id"
              class="topic-option"
              :class="{ selected: runSources.includes(s.id) }"
            >
              <input
                type="checkbox"
                v-model="runSources"
                :value="s.id"
                :disabled="busy"
              />
              <span>{{ s.name }}</span>
            </label>
          </div>
          <p v-if="!shownSources.length">没有匹配的来源</p>
          <p>
            {{
              chosen.length
                ? "本次选择不更改默认信息源。"
                : "请至少选择一个来源。"
            }}
          </p>
        </template>
        <p v-else class="alert">
          当前没有可执行的来源。请检查<a href="#sources">信息源连接状态</a>。
        </p>
        <p v-if="unavailable">
          {{ unavailable }} 个默认来源暂不可用，本次跳过。
        </p>
        <div v-if="!topics.length" class="alert">
          尚未配置 Workflow 主题。请先到
          <a href="#preferences" @click="creating = false">个人设置</a>
          创建主题、小标题和关键词，再回来选择本次要执行的主题。
        </div>
        <template v-else>
          <div class="topic-head">
            <strong>选择本次执行的主题 · 可多选</strong>
            <a href="#preferences" @click="creating = false">管理主题 →</a>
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
            本次只提交所选主题及其小标题和关键词。排除关键词和相似度阈值沿用个人设置（当前阈值
            {{ settings?.effective.keyword.threshold }}）。
          </p>
        </template>
        <label
          >最大采集数量
          <select id="maxItems" v-model.number="maxItems">
            <option v-for="n in [50, 100, 200, 500, 1000]" :key="n" :value="n">
              {{ n }} 条
            </option>
          </select>
          <small
            >按规范化 URL
            去重后的有效资讯计算。达到上限后不再发起新的来源或搜索请求，已发出请求正常结束；各来源自身
            limit 仍然生效。</small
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
    <p>{{ states[selected.status] }} · {{ date(selected.started_at) }}</p>
    <div v-if="selected.summary.filter" class="card">
      <strong>保留 {{ selected.summary.filter.kept }} 条资讯</strong>
      <br />
      <a href="#news">查看资讯库 →</a>
    </div>
    <div v-if="selected.summary.diagnostics" class="card diagnostics">
      <h4>采集诊断 · 分阶段结果</h4>
      <dl v-if="selected.summary.diagnostics.funnel" class="diag-grid">
        <template v-if="selected.summary.diagnostics.funnel.sources">
          <dt>来源状态</dt>
          <dd>
            成功 {{ selected.summary.diagnostics.funnel.sources.success }} ·
            无数据 {{ selected.summary.diagnostics.funnel.sources.empty }} ·
            失败
            {{ selected.summary.diagnostics.funnel.sources.failed }}
            <template v-if="selected.summary.diagnostics.funnel.sources.skipped"
              >· 未执行
              {{
                selected.summary.diagnostics.funnel.sources.skipped
              }}</template
            >
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.parse">
          <dt>解析结果</dt>
          <dd>
            有效 {{ selected.summary.diagnostics.funnel.parse.valid }} · 跳过
            {{ selected.summary.diagnostics.funnel.parse.skipped }}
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
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.keyword">
          <dt>关键词筛选</dt>
          <dd>
            保留 {{ selected.summary.diagnostics.funnel.keyword.kept }} · 排除
            {{ selected.summary.diagnostics.funnel.keyword.excluded }} · 失败
            {{ selected.summary.diagnostics.funnel.keyword.failed }}
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.duplicate">
          <dt>URL / 内容去重</dt>
          <dd>
            搜索重复
            {{ selected.summary.diagnostics.funnel.duplicate.search }} ·
            语义重复
            {{ selected.summary.diagnostics.funnel.duplicate.semantic }}
          </dd>
        </template>
        <template v-if="selected.summary.diagnostics.funnel.content">
          <dt>正文获取</dt>
          <dd>
            未取得正文
            {{ selected.summary.diagnostics.funnel.content.missing }} · 获取失败
            {{ selected.summary.diagnostics.funnel.content.failed }}
          </dd>
        </template>
        <template
          v-if="selected.summary.diagnostics.funnel.semantic?.considered"
        >
          <dt>语义筛选</dt>
          <dd>
            保留 {{ selected.summary.diagnostics.funnel.semantic.kept }} ·
            未达阈值
            {{ selected.summary.diagnostics.funnel.semantic.below_threshold }} ·
            排除词
            {{
              selected.summary.diagnostics.funnel.semantic.excluded_by_keyword
            }}
            · 无正文
            {{ selected.summary.diagnostics.funnel.semantic.missing_body }} ·
            重复
            {{ selected.summary.diagnostics.funnel.semantic.duplicate }}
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
            <template v-if="f.source_id"> · {{ f.source_id }}</template>
          </b>
          <span>{{ f.error_type }}</span>
          <p>{{ f.reason }}</p>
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
    <a v-if="selected.event_id" :href="'#events/' + selected.event_id"
      >查看追踪进展 →</a
    >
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
    <small>Trace ID</small><code>{{ selected.trace_id }}</code>
    <div v-for="e in errors" :key="e.occurred_at" class="alert">
      {{ date(e.occurred_at) }} · {{ stageLabel(e.stage) }} · {{ e.error_type
      }}<br />{{ e.reason }}
    </div>
    <button
      v-if="['queued', 'running'].includes(selected.status)"
      class="danger"
      @click="change(selected, 'cancel')"
    >
      取消任务
    </button>
    <button
      v-if="selected.status === 'failed'"
      @click="change(selected, 'resume')"
    >
      恢复任务
    </button>
  </Modal>
</template>
<style scoped>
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
.source-picker {
  grid-template-columns: repeat(auto-fill, minmax(min(100%, 175px), 1fr));
  max-height: 190px;
  overflow-wrap: anywhere;
}
.topic-head input[type="search"] {
  flex: 1;
  min-width: 0;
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
</style>
