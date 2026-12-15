<script setup lang="ts">
import { ref, onMounted, onUnmounted, computed, watch } from "vue";
import {
  Search,
  ExternalLink,
  Orbit,
  RefreshCw,
  Inbox,
  ChevronRight,
} from "@lucide/vue";
import { api, submit, website, date, notify, settings, type Page } from "./api";
import Pager from "./Pager.vue";
import Modal from "./Modal.vue";

type News = {
  id: string;
  title: string;
  source_id: string;
  last_seen_at: string;
  published_at: string | null;
  purged_at: string | null;
  event_id?: string | null;
  url: string;
  content: string;
  source_excerpt: string;
};
type Tracked = {
  id: string;
  title: string;
  updated_at: string;
  identity?: { subject: string; action: string; description: string } | null;
};
type Detail = Tracked & {
  latest_run?: {
    id: string;
    status: string;
    started_at: string;
    finished_at: string | null;
  };
  theme_continuities: { theme: string; appearances: { source_id: string }[] }[];
  diffusion_evidence: {
    kind: string;
    participants?: { source_id: string }[];
  }[];
  coverage: { source_id: string; event_evidence_observed: boolean }[];
  timeline: {
    time: string;
    summary: string;
    evidence: { url: string; source_id: string; quote: string }[];
  }[];
  communities: { source_id: string; time_bucket: string; news_count: number }[];
  news: {
    title: string;
    relation: string;
    evidence: { news_item_id: string; url: string; source_id: string };
  }[];
};
const props = defineProps<{ events: boolean }>();
const page = ref<Page<News | Tracked>>(),
  query = ref(""),
  term = ref(""),
  offset = ref(0),
  size = 10;
const story = ref<News>(),
  detail = ref<Detail>(),
  busy = ref(false),
  loading = ref(false);
const bucket = ref("active");
const policy = computed(() => settings.value?.server.retention);
const sources = computed(
  () => new Map(settings.value?.sources.map((s) => [s.id, s.name])),
);
const source = (id: string) => sources.value.get(id) ?? id;
const host = (url: string) => new URL(url).hostname;
const fullDate = (s: string) =>
  new Date(s).toLocaleString("zh-CN", { hour12: false });
const articles = computed(() => [
  ...new Map(
    detail.value?.news.map((n) => [n.evidence.news_item_id, n]),
  ).values(),
]);
const phase: Record<string, string> = {
  queued: "等待分析",
  running: "正在关联资讯",
  success: "已更新",
  partial: "部分完成",
  failed: "分析失败",
  cancelled: "已取消",
};
const tracking = computed(() =>
  ["running", "queued"].includes(detail.value?.latest_run?.status ?? ""),
);
let poll: number;
watch(tracking, (active) => {
  clearInterval(poll);
  if (active)
    poll = window.setInterval(async () => {
      const current = detail.value;
      if (!current || document.hidden) return;
      const next = await api<Detail>("/events/" + current.id);
      if (detail.value === current) {
        detail.value = next;
        if (!tracking.value) await load(offset.value);
      }
    }, 4000);
});
onUnmounted(() => clearInterval(poll));
const subject = ref(""),
  action = ref(""),
  anchors = ref(""),
  mode = ref("ai");
const counts = computed(() => {
  const map = new Map<string, Set<string>>();
  for (const { evidence: e } of detail.value?.news ?? []) {
    if (!map.has(e.source_id)) map.set(e.source_id, new Set());
    map.get(e.source_id)!.add(e.news_item_id);
  }
  return [...map]
    .map(([name, set]) => ({ name, count: set.size }))
    .sort((a, b) => b.count - a.count);
});
async function load(start = 0) {
  if (loading.value) return;
  loading.value = true;
  try {
    const q = props.events ? "" : term.value;
    page.value = await api<Page<News | Tracked>>(
      (props.events ? "/events" : "/news") +
        "?limit=" +
        size +
        "&offset=" +
        start +
        (props.events ? "" : "&bucket=" + bucket.value) +
        (q ? "&q=" + encodeURIComponent(q) : ""),
    );
    offset.value = start;
  } finally {
    loading.value = false;
  }
}
async function open(item: News | Tracked) {
  if ("source_id" in item) {
    subject.value = action.value = anchors.value = "";
    mode.value = "ai";
    story.value = await api<News>("/news/" + item.id);
  } else detail.value = await api<Detail>("/events/" + item.id);
}
async function enqueue() {
  if (busy.value) return;
  busy.value = true;
  try {
    if (story.value) {
      const phrases = [
        ...new Set(
          anchors.value
            .split(/[,，\n]/)
            .map((t) => t.trim())
            .filter(Boolean),
        ),
      ];
      if (
        mode.value === "rules" &&
        (phrases.length < 2 ||
          phrases.length > 12 ||
          phrases.some(
            (t) =>
              t.length < 2 ||
              t.length > 100 ||
              ![
                story.value!.title,
                story.value!.source_excerpt,
                story.value!.content,
              ]
                .join("\n")
                .toLowerCase()
                .includes(t.toLowerCase()),
          ))
      )
        throw Error("请填写 2 至 12 个不同的原文短语，每个 2 至 100 字");
      const identity = {
        subject: subject.value.trim(),
        action: action.value.trim(),
        anchors: phrases,
        description: subject.value.trim() + " · " + action.value.trim(),
      };
      const task = await submit("/events", {
        news_item_id: story.value.id,
        mode: mode.value,
        ...(mode.value === "rules" ? { identity } : {}),
      });
      story.value = undefined;
      location.hash = "events/" + task.event_id;
    } else if (detail.value) {
      const id = detail.value.id;
      await submit("/events/" + id + "/refresh", {});
      if (detail.value?.id === id)
        detail.value = await api<Detail>("/events/" + id);
    }
    notify("已提交，分析进度和结果将在事件详情中更新");
  } finally {
    busy.value = false;
  }
}
onMounted(async () => {
  await load();
  const id = location.hash.split("/")[1];
  if (props.events && id && /^[a-f0-9-]{36}$/.test(id))
    detail.value = await api<Detail>("/events/" + id);
});
function closeEvent() {
  detail.value = undefined;
  if (location.hash.startsWith("#events/"))
    history.replaceState(null, "", "#events");
}
</script>

<template>
  <div class="row heading">
    <h2>
      {{ events ? "事件追踪" : "资讯库" }} <em>{{ page?.total }}</em>
    </h2>
    <button class="soft" :disabled="loading" @click="load(offset)">
      <RefreshCw />刷新列表
    </button>
  </div>
  <p v-if="events">
    以一条资讯为起点，追踪同一事件的后续进展、来源分布与跨平台线索。采集新资讯后，打开事件并点击「更新追踪」重新检查库内证据。当前按需更新，不自动联网。
  </p>
  <div class="card">
    <template v-if="!events">
      <div class="row age">
        <button
          v-for="(label, key) in {
            active: '近期',
            archived: '已归档',
            expired: '已过期',
            all: '全部',
          }"
          :key="key"
          :aria-pressed="bucket === key"
          :class="{ soft: bucket !== key }"
          :disabled="loading"
          @click="
            bucket = key;
            load();
          "
        >
          {{ label }}
        </button>
      </div>
      <p v-if="policy">
        最后采集 {{ policy.archive_days }} 天后归档，{{
          policy.expire_days
        }}
        天后过期。{{
          policy.cleanup_enabled
            ? "每小时分批清理过期正文和摘要，保留事件和报告证据。"
            : "自动清理已关闭。"
        }}
      </p>
    </template>
    <form
      v-if="!events"
      class="search flex"
      @submit.prevent="
        term = query.trim();
        load();
      "
    >
      <input
        v-model="query"
        type="search"
        maxlength="200"
        placeholder="按标题搜索已保留的资讯"
        aria-label="资讯标题"
      /><button :disabled="loading"><Search />搜索</button>
    </form>
    <div class="empty" v-if="loading">读取中…</div>
    <div v-else-if="!page?.items.length" class="empty">
      <Inbox />
      <h3>
        {{
          events
            ? "还没有追踪的事件"
            : term
              ? "没有匹配的资讯"
              : "暂无已保留的资讯"
        }}
      </h3>
      <p>
        {{
          events
            ? "打开一篇资讯，选择「AI 识别并追踪」开始追踪。"
            : "采集完成后，可在这里查看标题、原文和来源。"
        }}
      </p>
      <a :href="events ? '#news' : '#tasks'"
        >{{ events ? "浏览资讯" : "前往工作台" }} →</a
      >
    </div>
    <div v-for="item in page?.items" :key="item.id" class="entry">
      <button class="link headline" @click="open(item)">
        {{ item.title }} <ChevronRight />
      </button>
      <div v-if="'source_id' in item" class="metadata">
        <b>{{ source(item.source_id) }}</b>
        <time v-if="item.published_at"
          >发布 {{ fullDate(item.published_at) }}</time
        >
        <time>最近采集 {{ fullDate(item.last_seen_at) }}</time>
        <span v-if="item.purged_at">正文已清理</span>
        <a
          v-if="website(item.url)"
          :href="website(item.url)"
          target="_blank"
          rel="noopener noreferrer"
          :title="item.url"
          >原文 · {{ host(item.url) }} <ExternalLink
        /></a>
      </div>
      <div v-else class="metadata">
        <span>{{ item.identity?.description || "等待识别事件" }}</span><time
          >更新于 {{ fullDate(item.updated_at) }}</time
        >
      </div>
    </div>
    <Pager
      v-if="page"
      :total="page.total"
      :size="size"
      :offset="offset"
      @move="load"
    />
  </div>
  <Modal v-if="story" title="资讯详情" @close="story = undefined">
    <article>
      <h2>{{ story.title }}</h2>
      <div class="row">
        <small
          >{{ source(story.source_id) }} · 最近采集
          {{ fullDate(story.last_seen_at) }}</small
        ><a
          v-if="website(story.url)"
          :href="website(story.url)"
          target="_blank"
          rel="noopener noreferrer"
          >查看原文 <ExternalLink
        /></a>
      </div>
      <p class="body">
        {{
          story.content ||
          story.source_excerpt ||
          (story.purged_at ? "过期内容已清理，请查看原文" : "暂无正文")
        }}
      </p>
    </article>
    <a v-if="story.event_id" :href="'#events/' + story.event_id"
      >打开已追踪事件 →</a
    >
    <form v-else @submit.prevent="enqueue">
      <p v-if="mode === 'ai'">
        使用<a href="#keys">个人分析密钥</a
        >识别事件，并关联库内相关资讯，生成时间线和来源分布。可能产生模型费用。
      </p>
      <button
        type="button"
        class="soft"
        :disabled="busy"
        @click="mode = mode === 'ai' ? 'rules' : 'ai'"
      >
        {{ mode === "ai" ? "高级选项 · 手动指定规则" : "返回 AI 自动识别" }}
      </button>
      <template v-if="mode === 'rules'">
        <div class="fields">
          <label
            >主体<input
              required
              minlength="2"
              maxlength="200"
              v-model="subject"
          /></label>
          <label
            >发生的事<input
              required
              minlength="2"
              maxlength="300"
              v-model="action"
          /></label>
        </div>
        <label
          >原文短语<textarea
            required
            v-model="anchors"
            placeholder="至少两个原文短语，用逗号分隔"
          />
        </label>
      </template>
      <button :disabled="busy">
        <Orbit />{{
          busy ? "提交中…" : mode === "ai" ? "AI 识别并追踪" : "按规则创建追踪"
        }}
      </button>
    </form>
  </Modal>
  <Modal v-if="detail" title="事件追踪" @close="closeEvent">
    <article>
      <h2>{{ detail.title }}</h2>
      <p>{{ detail.identity?.description || "正在等待事件识别结果" }}</p>
      <p v-if="detail.latest_run" role="status">
        {{ phase[detail.latest_run.status] }} ·
        {{
          fullDate(
            detail.latest_run.finished_at || detail.latest_run.started_at,
          )
        }}
        · {{ articles.length }} 条关联资讯
      </p>
      <p v-if="detail.latest_run?.status === 'failed'">
        请到<a href="#tasks">工作台</a>查看错误，处理后可恢复任务。
      </p>
    </article>
    <div class="row">
      <h3>来源分布 · {{ counts.length }} 个来源</h3>
      <button class="soft" :disabled="busy || tracking" @click="enqueue">
        <RefreshCw />更新追踪
      </button>
    </div>
    <p>每个来源按资讯 ID 去重，跨来源可能重复。</p>
    <div v-for="c in counts" :key="c.name" class="bar">
      <span>{{ source(c.name) }}</span><progress
        :max="counts[0].count"
        :value="c.count"
      /><b>{{ c.count }}</b>
    </div>
    <h3>事实时间线 · {{ detail.timeline.length }}</h3>
    <p>时间按采集观察或分析记录展示，不代表首次发布时间。</p>
    <div
      v-for="fact in detail.timeline"
      :key="fact.time + fact.summary"
      class="fact"
    >
      <small>{{ date(fact.time) }}</small>
      <div>{{ fact.summary }}</div>
      <template v-for="e in fact.evidence" :key="e.url + e.source_id"
        ><a
          v-if="website(e.url)"
          :href="website(e.url)"
          :title="e.quote"
          target="_blank"
          rel="noopener noreferrer"
          >{{ e.source_id }} ↗
        </a></template
      >
    </div>
    <p v-if="!detail.timeline.length">
      尚无已提取事实。可到<a href="#tasks">工作台</a>确认任务状态。
    </p>
    <h3>跨来源线索</h3>
    <p>
      {{ detail.theme_continuities.length }} 个共同主题 ·
      {{ detail.diffusion_evidence.length }}
      条引用或共享链接线索。共同话题和链接不能证明传播因果。
    </p>
    <p v-for="t in detail.theme_continuities" :key="t.theme">
      {{ t.theme }} ·
      {{ t.appearances.map((a) => source(a.source_id)).join("、") }}
    </p>
    <h3>关联原文 · {{ articles.length }}</h3>
    <div v-for="n in articles" :key="n.evidence.news_item_id" class="entry">
      <a
        v-if="website(n.evidence.url)"
        :href="website(n.evidence.url)"
        target="_blank"
        rel="noopener noreferrer"
        >{{ n.title || n.evidence.url }} ↗</a
      >
      <small> · {{ source(n.evidence.source_id) }}</small>
    </div>
  </Modal>
</template>
<style scoped>
.entry {
  padding: 16px 0;
  border-bottom: 1px solid #e3e7ef;
  overflow-wrap: anywhere;
}
.headline {
  display: flex;
  white-space: normal;
  text-align: left;
  justify-content: space-between;
  width: 100%;
  font-size: 16px;
  color: inherit;
  line-height: 1.5;
}
.metadata,
.age {
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-start;
  gap: 8px 18px;
}
.metadata {
  font-size: 13px;
  color: #606e86;
  align-items: center;
  margin-top: 8px;
}
.metadata a {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}
.metadata svg {
  width: 14px;
  height: 14px;
}
</style>
