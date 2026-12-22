<script setup lang="ts">
import WorkflowProgress from "../workflow/WorkflowProgress.vue";
import { useWorkflowProgress } from "../workflow/workflowProgress";
import { ref, onMounted, computed } from "vue";
import {
  Search,
  ExternalLink,
  RefreshCw,
  Inbox,
  ChevronRight,
  Trash2,
} from "@lucide/vue";
import { api, website, date, notify, settings, type Page } from "../../api";
import Pager from "../../shared/Pager.vue";
import Modal from "../../shared/Modal.vue";

type News = {
  category?: string;
  tasks: { run_id: string; task_title: string; task_type: string; started_at: string; categories: string[] }[];
  id: string;
  title: string;
  tags: string[];
  source_id: string;
  last_seen_at: string;
  published_at: string | null;
  purged_at: string | null;
  ai_summary: string | null;
  url: string;
  source_excerpt: string;
};
const props = defineProps<{ runId?: string }>();
const page = ref<Page<News> & { unique_total?: number }>(),
  query = ref(""),
  term = ref(""),
  offset = ref(0),
  size = 10;
const story = ref<News>(),
  deleting = ref(""),
  clearing = ref(false),
  loading = ref(false);
const category = ref("");
const bucket = ref("active");
const policy = computed(() => settings.value?.server.retention);
const sources = computed(
  () => new Map(settings.value?.sources.map((s) => [s.id, s.name])),
);
const source = (id: string) => sources.value.get(id) ?? id;
const host = (url: string) => new URL(url).hostname;
const investigationLink = (item: News) => "#agent/investigate/" + encodeURIComponent(
  "调查这条资讯涉及的事件：" + item.title.slice(0, 600) + "。以资讯 ID " + item.id +
  "、原链接 " + item.url.slice(0, 2000) + " 为线索，核实事件经过、关键事实与争议，并给出来源引用。",
);
const fullDate = (s: string) =>
  new Date(s).toLocaleString("zh-CN", { hour12: false });
const taskLink = (task: News["tasks"][number]) =>
  task.task_type === "agent" ? "#investigation/" + task.run_id : "#tasks/run/" + task.run_id;
function groupStart(index: number) {
  const rows = page.value?.items ?? [];
  const current = rows[index], previous = rows[index - 1];
  return current && (!previous || current.category !== previous.category);
}
const visibleTasks = (item: News) => item.tasks.filter(task =>
  !item.category || item.category === "未分类" || task.categories.includes(item.category));
const live = useWorkflowProgress(
  () => load(offset.value, true),
  true,
  true,
);
let generation = 0;
let reload = false;
async function load(start = 0, background = false) {
  if (loading.value) {
    reload ||= background;
    return;
  }
  const current = ++generation;
  if (!background) loading.value = true;
  try {
    const result = await api<Page<News> & { unique_total?: number }>(
      "/news?limit=" +
        size +
        "&offset=" +
        start +
        "&bucket=" +
        bucket.value +
        "&group_by_category=true" +
        (props.runId ? "&run_id=" + encodeURIComponent(props.runId) : "") +
        (category.value
          ? "&category=" + encodeURIComponent(category.value)
          : "") +
        (term.value ? "&q=" + encodeURIComponent(term.value) : ""),
    );
    if (generation === current) {
      page.value = result;
      offset.value = start;
    }
  } finally {
    if (!background) loading.value = false;
    if (reload && !loading.value) {
      reload = false;
      void load(offset.value, true);
    }
  }
}
async function open(item: News) {
  story.value = await api<News>("/news/" + item.id);
}
async function removeNews(item: News) {
  if (deleting.value) return;
  if (
    !window.confirm(
      `确认删除资讯「${item.title.slice(0, 60)}」？\n\n将同时清理该资讯的采集观察记录。`,
    )
  )
    return;
  deleting.value = item.id;
  try {
    await api("/news/" + item.id, "DELETE");
    if (story.value?.id === item.id) story.value = undefined;
    notify("资讯已删除");
    const current = page.value;
    const nextOffset =
      current?.items.length === 1 && offset.value > 0
        ? Math.max(0, offset.value - size)
        : offset.value;
    await load(nextOffset);
  } catch (error) {
    notify(
      error instanceof Error ? error.message : "删除失败，请稍后重试",
      true,
    );
  } finally {
    deleting.value = "";
  }
}
async function clearAllNews() {
  if (clearing.value) return;
  if (
    !window.confirm(
      "确认一键清空资讯库中的全部资讯？\n\n将删除当前账户的所有资讯及其采集观察记录，不受当前分类、状态或搜索条件限制，操作不可撤销。任务和报告保留。",
    )
  )
    return;
  clearing.value = true;
  try {
    const result = await api<{ deleted: number }>("/news", "DELETE");
    story.value = undefined;
    category.value = "";
    term.value = "";
    query.value = "";
    notify(`已清空 ${result.deleted} 条资讯`);
    await load(0);
  } catch (error) {
    notify(
      error instanceof Error ? error.message : "清空失败，请稍后重试",
      true,
    );
  } finally {
    clearing.value = false;
  }
}
onMounted(async () => {
  await load();
});
</script>

<template>
  <div class="row heading">
    <h2>
      资讯库 <em>{{ page?.unique_total ?? page?.total }} 条资讯 · {{ page?.total }} 个分类条目</em>
    </h2>
    <div class="actions">
      <button
        class="soft danger"
        :disabled="loading || clearing || !!deleting"
        title="删除全部资讯及采集观察（不可撤销）"
        aria-label="一键清空全部资讯"
        @click="clearAllNews"
      >
        <Trash2 />{{ clearing ? "清空中…" : "一键清空" }}
      </button>
      <button class="soft" :disabled="loading" @click="load(offset)">
        <RefreshCw />刷新列表
      </button>
    </div>
  </div>
  <WorkflowProgress :active="live" />
  <p v-if="runId">当前仅显示任务 {{ runId.slice(0, 8) }} 的资讯。<a href="#news">查看全部任务</a></p>
  <div class="card">
    <button
      v-if="category"
      class="soft"
      @click="
        category = '';
        load();
      "
    >
      分类 · {{ category }} ×
    </button>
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
    <form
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
      <h3>{{ term ? "没有匹配的资讯" : "暂无已保留的资讯" }}</h3>
      <p>采集完成后，可在这里查看标题、原文和来源。</p>
      <a href="#tasks">前往工作台 →</a>
    </div>
    <template v-for="(item, index) in page?.items" :key="item.category + ':' + item.id">
    <h3 v-if="groupStart(index)">{{ item.category || '未分类' }}</h3>
    <div class="entry">
      <button class="link headline" @click="open(item)">
        {{ item.title }} <ChevronRight />
      </button>
      <div class="metadata">
        <b>{{ source(item.source_id) }}</b><button
          class="link"
          v-for="tag in item.tags"
          :key="tag"
          @click="
            category = tag;
            load();
          "
        >
          {{ tag }}
        </button>
        <time v-if="item.published_at"
          >发布 {{ fullDate(item.published_at) }}</time
        >
        <time>最近采集 {{ fullDate(item.last_seen_at) }}</time>
        <span v-if="item.purged_at">摘要已清理</span>
        <a
          v-if="website(item.url)"
          :href="website(item.url)"
          target="_blank"
          rel="noopener noreferrer"
          :title="item.url"
          >原文 · {{ host(item.url) }} <ExternalLink
        /></a>
        <a :href="investigationLink(item)">调查此事件</a>
        <button
          class="link danger"
          :disabled="!!deleting"
          :aria-label="'删除资讯 ' + item.title"
          @click="removeNews(item)"
        >
          {{ deleting === item.id ? "删除中…" : "删除" }}
        </button>
        <span>所属任务：</span>
        <a v-for="task in visibleTasks(item)" :key="task.run_id" :href="taskLink(task)"
           :title="task.task_title + ' · ' + fullDate(task.started_at) + ' · ' + task.run_id">
          {{ date(task.started_at) }} · {{ task.task_title.slice(0, 36) }} · {{ task.run_id.slice(0, 8) }}
        </a>
        <span v-if="!visibleTasks(item).length">历史任务已删除或未关联任务</span>
      </div>
    </div>
    </template>
    <Pager
      v-if="page"
      :total="page.total"
      :size="size"
      :offset="offset"
      @move="load"
    />
  </div>
  <p v-if="policy">
    最后采集 {{ policy.archive_days }} 天后归档，{{
      policy.expire_days
    }}
    天后过期。{{
      policy.cleanup_enabled
        ? "每小时分批清理过期摘要，保留报告证据。"
        : "自动清理已关闭。"
    }}
  </p>
  <Modal v-if="story" title="资讯详情" @close="story = undefined">
    <article>
      <h2>{{ story.title }}</h2>
      <div class="row">
        <small
          >{{ source(story.source_id) }}<template v-if="story.published_at">
            · 发布 {{ fullDate(story.published_at) }}</template
          >
          · 最近采集
          {{ fullDate(story.last_seen_at) }}</small
        ><a
          v-if="website(story.url)"
          :href="website(story.url)"
          target="_blank"
          rel="noopener noreferrer"
          >查看原文 <ExternalLink
        /></a>
        <a :href="investigationLink(story)">调查此事件</a>
        <button
          class="soft danger"
          :disabled="!!deleting"
          @click="removeNews(story)"
        >
          {{ deleting === story.id ? "删除中…" : "删除资讯" }}
        </button>
      </div>
      <h3>来源摘要</h3>
      <p class="body">
        {{
          story.source_excerpt ||
          "暂无摘要，请查看原文"
        }}
      </p>
      <template v-if="story.ai_summary">
        <h3>AI 摘要</h3>
        <p class="body">{{ story.ai_summary }}</p>
      </template>
      <h3>分类</h3><p>{{ story.tags.join('、') || '未分类' }}</p>
      <h3>所属任务</h3>
      <p v-for="task in story.tasks" :key="task.run_id"><a :href="taskLink(task)">{{ date(task.started_at) }} · {{ task.task_title }} · {{ task.run_id.slice(0, 8) }}</a></p>
    </article>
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
.danger {
  color: #b42318;
}
</style>
