<script setup lang="ts">
import { ref, onMounted, computed } from "vue";
import {
  Search,
  ExternalLink,
  Orbit,
  RefreshCw,
  Inbox,
  ChevronRight,
} from "@lucide/vue";
import { api, submit, website, date, notify, type Page } from "./api";
import Pager from "./Pager.vue";
import Modal from "./Modal.vue";

type News = {
  id: string;
  title: string;
  source_id: string;
  last_seen_at: string;
  url: string;
  content: string;
  source_excerpt: string;
};
type Tracked = { id: string; title: string; updated_at: string };
type Detail = Tracked & {
  coverage: { source_id: string; event_evidence_observed: boolean }[];
  timeline: {
    time: string;
    summary: string;
    evidence: { url: string; source_id: string; quote: string }[];
  }[];
  communities: { source_id: string; time_bucket: string; news_count: number }[];
  news: {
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
const create = ref(false),
  subject = ref(""),
  action = ref(""),
  anchors = ref(""),
  mode = ref("rules");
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
        (q ? "&q=" + encodeURIComponent(q) : ""),
    );
    offset.value = start;
  } finally {
    loading.value = false;
  }
}
async function open(item: News | Tracked) {
  if ("source_id" in item) {
    create.value = false;
    subject.value = action.value = anchors.value = "";
    mode.value = "rules";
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
      await submit("/events", {
        news_item_id: story.value.id,
        mode: mode.value,
        ...(mode.value === "rules" ? { identity } : {}),
      });
      story.value = undefined;
      location.hash = "events";
    } else if (detail.value) {
      await submit("/events/" + detail.value.id + "/refresh", {});
      detail.value = undefined;
    }
    notify("已提交事件刷新任务，可在工作台查看进度");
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
  <div class="card">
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
            ? "打开一篇资讯，选择「创建事件」开始追踪。"
            : "采集完成后，可在这里查看标题、原文和来源。"
        }}
      </p>
      <a :href="events ? '#news' : '#tasks'"
        >{{ events ? "浏览资讯" : "前往工作台" }} →</a
      >
    </div>
    <button
      class="item story"
      v-for="item in page?.items"
      :key="item.id"
      @click="open(item)"
    >
      <span
        ><small>{{
          "source_id" in item
            ? item.source_id + " · " + date(item.last_seen_at)
            : "更新于 " + date(item.updated_at)
        }}</small>
        {{ item.title }}</span
      ><ChevronRight />
    </button>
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
        <small>{{ story.source_id }}</small
        ><a
          v-if="website(story.url)"
          :href="website(story.url)"
          target="_blank"
          rel="noopener noreferrer"
          >查看原文 <ExternalLink
        /></a>
      </div>
      <p class="body">
        {{ story.content || story.source_excerpt || "暂无正文" }}
      </p>
    </article>
    <button v-if="!create" @click="create = true"><Orbit />创建事件</button>
    <form v-else @submit.prevent="enqueue">
      <label
        >识别方式<select v-model="mode">
          <option value="rules">手动指定规则</option>
          <option value="ai">AI 提取（使用个人分析密钥）</option>
        </select></label
      >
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
      <button :disabled="busy">创建并刷新事件</button>
    </form>
  </Modal>
  <Modal v-if="detail" title="事件追踪" @close="closeEvent">
    <article>
      <h2>{{ detail.title }}</h2>
    </article>
    <div class="row">
      <h3>来源分布 · {{ counts.length }} 个来源</h3>
      <button class="soft" :disabled="busy" @click="enqueue">
        <RefreshCw />刷新事件
      </button>
    </div>
    <p>每个来源按资讯 ID 去重，跨来源可能重复。</p>
    <div v-for="c in counts" :key="c.name" class="bar">
      <span>{{ c.name }}</span
      ><progress :max="counts[0].count" :value="c.count" /><b>{{ c.count }}</b>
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
  </Modal>
</template>
