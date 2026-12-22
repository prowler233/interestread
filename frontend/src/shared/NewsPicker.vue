<script setup lang="ts">
import { ref, onMounted, onUnmounted } from "vue";
import { api, date, type Page } from "../api";

type News = { id: string; title: string; source_excerpt?: string; published_at?: string | null };
const selected = defineModel<News[]>({ required: true });
const props = defineProps<{ disabled?: boolean; initiallyOpen?: boolean }>();
const open = ref(Boolean(props.initiallyOpen)), query = ref(""), term = ref(""), busy = ref(false), error = ref("");
const page = ref<Page<News>>(), offset = ref(0);
const size = 6;
let request = 0;
onUnmounted(() => request++);
onMounted(() => { if (open.value) void load(); });
async function load(start = 0) {
  const current = ++request;
  busy.value = true;
  error.value = "";
  try {
    const result = await api<Page<News>>("/news?limit=" + size + "&offset=" + start + "&bucket=all" + (term.value ? "&q=" + encodeURIComponent(term.value) : ""));
    if (request !== current) return;
    page.value = result;
    offset.value = start;
  } catch (e) {
    if (request === current) error.value = e instanceof Error ? e.message : "资讯读取失败，请重试";
  } finally { if (request === current) busy.value = false; }
}
function toggle() {
  open.value = !open.value;
  if (open.value && !page.value) void load();
}
function choose(item: News) {
  if (props.disabled) return;
  if (selected.value.some(row => row.id === item.id)) selected.value = selected.value.filter(row => row.id !== item.id);
  else if (selected.value.length < 5) selected.value = [...selected.value, { id: item.id, title: item.title }];
}
function search() { term.value = query.value.trim(); void load(); }
</script>
<template>
  <section class="news-picker" aria-label="选择资讯库事件">
    <button type="button" class="soft" :disabled="disabled" :aria-expanded="open" @click="toggle">{{ open ? "收起资讯库" : "从资讯库选择事件" }}</button>
    <p class="hint">可以直接提问，也可以选择最多 5 条资讯作为调查线索。</p>
    <div v-if="selected.length" class="selected-news" aria-label="已选择的事件">
      <div v-for="item in selected" :key="item.id" class="selected-item"><span>{{ item.title }}</span><button type="button" class="link" :disabled="disabled" :aria-label="'移除事件：' + item.title" @click="choose(item)">移除</button></div>
    </div>
    <div v-if="open" class="picker-panel">
      <div class="picker-search"><input v-model="query" type="search" maxlength="200" aria-label="搜索资讯库事件" placeholder="搜索事件标题" :disabled="disabled" @keydown.enter.prevent="search" /><button type="button" class="soft" :disabled="busy || disabled" @click="search">搜索</button></div>
      <p v-if="error" role="alert">{{ error }} <button type="button" class="link" :disabled="busy || disabled" @click="load(offset)">重试</button></p>
      <p v-else-if="busy" role="status">正在读取资讯…</p>
      <template v-else>
        <p v-if="!page?.items.length">{{ term ? "没有找到相关事件，换个关键词试试，或直接输入问题。" : "资讯库还没有事件，可以先直接提问。" }}</p>
        <label v-for="item in page?.items" :key="item.id" class="news-option">
          <input type="checkbox" :checked="selected.some(row => row.id === item.id)" :disabled="disabled || (selected.length >= 5 && !selected.some(row => row.id === item.id))" @change="choose(item)" />
          <span><strong>{{ item.title }}</strong><small v-if="item.published_at">{{ date(item.published_at) }}</small><small v-if="item.source_excerpt">{{ item.source_excerpt.slice(0, 130) }}</small></span>
        </label>
        <div v-if="page && page.total > size" class="picker-pagination"><button type="button" class="soft" :disabled="disabled || offset === 0" @click="load(offset - size)">上一页</button><span>{{ offset + 1 }}–{{ Math.min(offset + size, page.total) }} / {{ page.total }}</span><button type="button" class="soft" :disabled="disabled || offset + size >= page.total" @click="load(offset + size)">下一页</button></div>
      </template>
      <small>已选 {{ selected.length }} / 5 · 选择后可补充问题，也可直接开始调查。</small>
    </div>
  </section>
</template>
<style scoped>
.news-picker { margin-block: 12px; }
.hint, small { color: var(--muted); font-size: 13px; }
.picker-panel { border: 1px solid var(--line); border-radius: 12px; padding: 14px; margin-top: 12px; }
.picker-search, .picker-pagination { display: flex; align-items: center; gap: 10px; }
.picker-search input { min-width: 0; flex: 1; }
.selected-news { display: grid; gap: 8px; margin-block: 12px; }
.selected-item { display: flex; align-items: start; justify-content: space-between; gap: 12px; background: var(--bg); border: 1px solid var(--line); border-radius: 8px; padding: 10px; }
.news-option { display: flex; align-items: start; gap: 10px; padding: 12px 0; border-bottom: 1px solid var(--line); cursor: pointer; }
.news-option input { width: auto; flex: none; margin-top: 4px; }
.news-option span { min-width: 0; }
.news-option strong, .news-option small { display: block; overflow-wrap: anywhere; }
.picker-pagination { justify-content: space-between; margin-block: 12px; flex-wrap: wrap; }
</style>
