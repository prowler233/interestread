<script setup lang="ts">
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
  date,
  settings,
  notify,
  download,
  submit,
  type Page,
} from "./api";
import Modal from "./Modal.vue";
import Pager from "./Pager.vue";

type Run = {
  run_id: string;
  event_id: string | null;
  task_type: string;
  started_at: string;
  status: string;
  trace_id: string;
  error_count: number;
};
type Usage = {
  active: number;
  active_limit: number;
  today: number;
  daily_limit: number;
  requests_per_minute: number;
  resets_at: string;
};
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
  model = ref("");
const models = settings.value!.server.llm.providers.flatMap((p) =>
  p.models.map((m) => ({ provider: p.provider, model: m })),
);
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
      api<Page<Run>>("/runs?limit=" + size + "&offset=" + start),
    ]);
    usage.value = u;
    runs.value = list;
    offset.value = start;
  } finally {
    loading.value = false;
  }
}
async function create() {
  if (busy.value) return;
  busy.value = true;
  try {
    const body =
      mode.value === "workflow"
        ? { task_type: "workflow" }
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
let timer: number;
onMounted(async () => {
  timer = window.setInterval(() => {
    if (
      !document.hidden &&
      usage.value?.active &&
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
    <button id="new" @click="creating = true"><Plus />新建任务</button>
  </div>
  <div class="metrics">
    <article class="card" v-for="m in metrics" :key="m.title">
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
    </article>
  </div>
  <div class="card">
    <div class="row">
      <h3>
        任务记录 <em>{{ runs?.total }}</em>
      </h3>
      <button id="reload" class="soft" :disabled="loading" @click="refresh()">
        <RefreshCw />刷新
      </button>
    </div>
    <div id="runs">
      <div v-if="!runs" class="empty">读取中…</div>
      <div v-else-if="!runs.total" class="empty">
        <Inbox />
        <h3>还没有任务</h3>
        <p>输入一个调查问题，或选择资讯来源开始采集。</p>
        <button class="soft" @click="creating = true">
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
            }}<small>{{ run.run_id.slice(0, 8) }}</small></span
          >
        </button>
        <time>{{ date(run.started_at) }}</time><b
          :class="['badge', run.status]"
          >{{ states[run.status] }}</b
        >
        <div class="actions">
          <a v-if="run.event_id" :href="'#events/' + run.event_id">查看事件</a
          ><button
            v-else-if="['success', 'partial'].includes(run.status)"
            class="link"
            @click="download(run.run_id, run.task_type === 'agent')"
          >
            <Download />{{
              run.task_type === "agent" ? "报告" : "结果"
            }}</button
          ><a
            v-if="run.task_type === 'agent'"
            :href="'#investigation/' + run.run_id"
            >调查详情</a
          >
          <button v-else class="link" @click="inspect(run)">详情</button>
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
      <label
        >执行方式<select id="mode" v-model="mode">
          <option value="agent">Agent 调查</option>
          <option value="workflow">Workflow 采集</option>
        </select></label
      >
      <template v-if="mode === 'agent'">
        <label
          >分析服务商 / 模型<select id="model" v-model="model">
            <option value="">服务端默认模型</option>
            <option v-for="(m, i) in models" :key="i" :value="String(i)">
              {{ m.provider }} / {{ m.model }}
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
            placeholder="描述事件、时间范围和你希望核实的问题"
          ></textarea>
        </label>
        <p>
          使用个人分析密钥。全网搜索需单独配置<a href="#keys">搜索密钥</a>。
        </p>
      </template>
      <p v-else>
        已选择 <a href="#sources">{{ settings?.effective.source_ids.length }} 个信息源</a>，使用<a
          href="#preferences"
          >个人设置</a
        >中保存的关键词。
      </p>
      <button
        :disabled="
          busy ||
          (mode === 'agent'
            ? !question.trim()
            : !settings?.effective.source_ids.length)
        "
      >
        提交任务
      </button>
    </form>
  </Modal>
  <Modal v-if="selected" title="任务详情" @close="selected = undefined">
    <p>{{ states[selected.status] }} · {{ date(selected.started_at) }}</p>
    <small>任务 ID</small><code>{{ selected.run_id }}</code>
    <small>Trace ID</small><code>{{ selected.trace_id }}</code>
    <div v-for="e in errors" :key="e.occurred_at" class="alert">
      {{ date(e.occurred_at) }} · {{ e.stage }} · {{ e.error_type }}<br />{{
        e.reason
      }}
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
