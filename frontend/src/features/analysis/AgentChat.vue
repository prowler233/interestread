<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from "vue";
import { MessageSquare, Send, Plus, Paperclip } from "@lucide/vue";
import { api, settings, submit, type Page } from "../../api";
import NewsPicker from "../../shared/NewsPicker.vue";

type News = { id: string; title: string };
type Exchange = { run_id: string; question: string; answer: string | null; status: string; started_at: string; selected_news?: { news_item_id: string; title: string }[] };
type Progress = { status: string; question: string; started_at: string; report_ready: boolean; expired: boolean; plan?: { phase: string }; termination_error?: { message: string; suggestion: string }; conversation?: { can_followup: boolean; blocked_reason: string | null; next_run_id?: string | null } };
const props = defineProps<{ initialQuestion?: string; conversationId?: string }>();
const question = ref(props.initialQuestion || "");
const selectedNews = ref<News[]>([]);
const busy = ref(false), loading = ref(false), error = ref("");
const exchanges = ref<Exchange[]>([]), total = ref(0), progress = ref<Progress>();
const pickerOpen = ref(false), transcript = ref<HTMLElement>(), input = ref<HTMLTextAreaElement>();
const showLatest = ref(true);
const provider = computed(() => settings.value?.server.llm.default_provider);
const hasKey = computed(() => settings.value?.server.credentials.some(key => key.purpose === "analysis" && key.provider === provider.value));
const generating = computed(() => ["queued", "running"].includes(progress.value?.status || ""));
const canSend = computed(() => !busy.value && (question.value.trim() || selectedNews.value.length)
  && (props.conversationId ? progress.value?.conversation?.can_followup : hasKey.value));
const statusText = computed(() => progress.value?.status === "queued" ? "正在等待回复…"
  : progress.value?.plan?.phase === "synthesis" ? "正在整理回答…" : "正在查阅资料并准备回答…");
let timer: number | undefined, disposed = false, generation = 0;
let pending: { question: string; selected_news_ids: string[]; request_id: string } | undefined;
async function scrollLatest() {
  await nextTick();
  if (showLatest.value && transcript.value) transcript.value.scrollTop = transcript.value.scrollHeight;
}
function trackScroll() {
  const node = transcript.value;
  if (node) showLatest.value = node.scrollHeight - node.scrollTop - node.clientHeight < 100;
}
async function refresh(older = false) {
  if (!props.conversationId || loading.value || disposed) return;
  clearTimeout(timer);
  const current = generation;
  const path = "/runs/" + props.conversationId;
  loading.value = true;
  try {
    const [state, page] = await Promise.all([
      api<Progress>(path + "/analysis/progress?limit=1"),
      api<Page<Exchange>>(path + "/analysis/dialogue?limit=20&offset=" + (older ? exchanges.value.length : 0)),
    ]);
    if (disposed || generation !== current) return;
    progress.value = state;
    const merged = new Map(exchanges.value.map(item => [item.run_id, item]));
    for (const item of page.items) merged.set(item.run_id, item);
    exchanges.value = [...merged.values()].sort((a, b) => a.started_at.localeCompare(b.started_at) || a.run_id.localeCompare(b.run_id));
    total.value = page.total;
    error.value = "";
    if (!older) await scrollLatest();
  } catch (e) {
    if (!disposed && generation === current) error.value = e instanceof Error ? e.message : "对话加载失败，请重试。";
  } finally {
    if (generation === current) {
      loading.value = false;
      if (!disposed && (generating.value || error.value) && !document.hidden)
        timer = window.setTimeout(() => refresh(), 4000);
    }
  }
}
async function send() {
  if (!canSend.value) return;
  const text = question.value.trim() || "请结合所选事件，介绍事件经过、关键事实和争议，并给出依据。";
  const selected_news_ids = selectedNews.value.map(item => item.id);
  busy.value = true;
  error.value = "";
  try {
    let created: { run_id: string };
    if (props.conversationId) {
      if (pending?.question !== text || JSON.stringify(pending.selected_news_ids) !== JSON.stringify(selected_news_ids))
        pending = { question: text, selected_news_ids, request_id: crypto.randomUUID() };
      created = await api("/runs/" + props.conversationId + "/analysis/questions", "POST", pending);
    } else {
      created = await submit("/runs", { task_type: "agent", question: text, selected_news_ids });
    }
    question.value = "";
    selectedNews.value = [];
    pickerOpen.value = false;
    showLatest.value = true;
    location.hash = "agent/" + created.run_id;
  } catch (e) {
    error.value = e instanceof Error ? e.message : "发送失败，消息已保留，可重新发送。";
  } finally {
    busy.value = false;
    await nextTick();
    input.value?.focus();
  }
}
function onKeydown(event: KeyboardEvent) {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing && event.keyCode !== 229) {
    event.preventDefault();
    void send();
  }
}
function visible() { if (!document.hidden) void refresh(); else clearTimeout(timer); }
watch(() => props.conversationId, () => {
  generation++;
  clearTimeout(timer);
  loading.value = false;
  progress.value = undefined;
  exchanges.value = [];
  total.value = 0;
  pending = undefined;
  void refresh();
});
onMounted(() => {
  void refresh();
  document.addEventListener("visibilitychange", visible);
});
onUnmounted(() => {
  disposed = true;
  generation++;
  clearTimeout(timer);
  document.removeEventListener("visibilitychange", visible);
});
</script>
<template>
  <section class="agent-chat" aria-label="Agent 对话">
    <header class="chat-header"><h2><MessageSquare />Agent 对话</h2><div class="chat-links"><a href="#tasks">历史对话</a><a href="#agent"><Plus />新对话</a></div></header>
    <div ref="transcript" class="transcript" role="log" aria-label="聊天记录" aria-live="polite" @scroll="trackScroll">
      <button v-if="exchanges.length < total" type="button" class="soft older" :disabled="loading" @click="refresh(true)">加载更早的消息</button>
      <div v-if="!conversationId" class="message assistant"><small>Agent</small><div class="message-body">你好，想聊些什么？你可以直接提问，也可以附上资讯库里的事件，我们一起看看。</div></div>
      <p v-else-if="loading && !exchanges.length" class="loading" role="status">正在加载对话…</p>
      <template v-for="exchange in exchanges" :key="exchange.run_id">
        <div class="message user"><small>你</small><div class="message-body"><p>{{ exchange.question }}</p><ul v-if="exchange.selected_news?.length" class="attachments" aria-label="引用的事件"><li v-for="item in exchange.selected_news" :key="item.news_item_id"><Paperclip />{{ item.title }}</li></ul></div></div>
        <div class="message assistant"><small>Agent</small><div class="message-body">
          <p v-if="exchange.answer">{{ exchange.answer }}</p>
          <p v-else-if="['queued', 'running'].includes(exchange.status)" class="replying" role="status"><span class="pulse"></span>{{ statusText }}</p>
          <p v-else>{{ exchange.status === 'paused' ? '回复已暂停。' : '这次未能生成回答。你可以查看详情并重试。' }}</p>
          <a v-if="exchange.answer || !['queued', 'running'].includes(exchange.status)" class="report-link" :href="'#investigation/' + exchange.run_id + '/report'">{{ exchange.answer ? '查看完整回答与来源' : '查看详情' }}</a>
        </div></div>
      </template>
      <div v-if="conversationId && progress && !exchanges.length && !loading" class="message user"><small>你</small><div class="message-body">{{ progress.question }}</div></div>
    </div>
    <div class="composer-area">
      <p v-if="error" class="alert" role="alert">{{ error }} <button v-if="conversationId" type="button" class="link" :disabled="loading" @click="refresh()">重新加载</button></p>
      <p v-if="progress?.conversation?.next_run_id" class="chat-notice">这段对话有新消息。<a :href="'#agent/' + progress.conversation.next_run_id">继续最新对话</a></p>
      <p v-else-if="progress && !generating && !progress.conversation?.can_followup" class="chat-notice">{{ progress.conversation?.blocked_reason || "当前对话暂不能继续。" }} <a href="#agent">新建对话</a><a v-if="!progress.expired" :href="'#investigation/' + conversationId + '/report'">查看详情</a></p>
      <p v-if="!conversationId && !hasKey" class="chat-notice">还未配置分析密钥，可先输入问题，再到<a href="#keys">API 密钥</a>完成配置。</p>
      <form class="chat-composer" @submit.prevent="send">
        <div v-if="pickerOpen"><NewsPicker v-model="selectedNews" :disabled="busy" initially-open /></div>
        <div v-else-if="selectedNews.length" class="selected-summary">已附上 {{ selectedNews.length }} 条事件 <button type="button" class="link" @click="pickerOpen = true">查看或移除</button></div>
        <label class="input-label" for="agent-message">消息</label>
        <textarea id="agent-message" ref="input" v-model="question" rows="2" maxlength="4000" :disabled="busy" :required="!selectedNews.length" :aria-describedby="'chat-input-hint'" placeholder="发消息，或选择资讯库事件一起聊…" @keydown="onKeydown" />
        <div class="composer-toolbar"><button type="button" class="soft attach" :disabled="busy" :aria-expanded="pickerOpen" @click="pickerOpen = !pickerOpen"><Paperclip />{{ selectedNews.length ? `已选 ${selectedNews.length} 条事件` : '选择资讯库事件' }}</button><button type="submit" class="send" :disabled="!canSend" aria-label="发送消息"><Send />{{ busy ? '发送中…' : '发送' }}</button></div>
      </form>
      <small id="chat-input-hint" class="input-hint">{{ generating ? 'Agent 正在回复，你可以先输入下一条消息。' : 'Enter 发送，Shift + Enter 换行' }}</small>
    </div>
  </section>
</template>
<style scoped>
.agent-chat { max-width: 960px; margin: 0 auto; height: calc(100dvh - 116px); min-height: 460px; display: flex; flex-direction: column; }
.chat-header, .chat-links, .composer-toolbar { display: flex; align-items: center; justify-content: space-between; gap: 16px; }
.chat-header { padding-bottom: 16px; border-bottom: 1px solid var(--line); }
.chat-header h2, .chat-links a { display: flex; align-items: center; gap: 8px; margin: 0; }
.chat-links { font-size: 13px; }
.transcript { flex: 1; min-height: 0; overflow-y: auto; padding: 24px 12px 28px; overscroll-behavior: contain; }
.message { display: flex; flex-direction: column; align-items: flex-start; margin-bottom: 24px; }
.message > small { color: var(--muted); font-size: 12px; margin-bottom: 6px; }
.message.user { align-items: flex-end; }
.message-body { max-width: 88%; padding: 14px 18px; border-radius: 16px; background: white; border: 1px solid var(--line); white-space: pre-wrap; overflow-wrap: anywhere; line-height: 1.8; }
.user .message-body { background: #efedff; border-color: #e1dcff; }
.message-body p { margin: 0; }
.attachments { padding-left: 0; list-style: none; margin: 10px 0 0; font-size: 13px; }
.attachments li { display: flex; gap: 6px; align-items: start; }
.attachments svg { width: 15px; flex: none; margin-top: 4px; }
.report-link { display: inline-block; margin-top: 12px; font-size: 12px; }
.composer-area { flex: none; padding-top: 12px; }
.chat-composer { border: 1px solid var(--line); background: white; border-radius: 16px; padding: 12px 16px; box-shadow: 0 4px 20px #20243906; }
.chat-composer textarea { border: 0; box-shadow: none; resize: vertical; min-height: 64px; max-height: 180px; padding: 8px 0; background: transparent; }
.chat-composer textarea:focus { outline: none; box-shadow: none; }
.chat-composer :deep(.picker-panel) { max-height: 240px; overflow-y: auto; }
.chat-composer:focus-within { border-color: var(--accent); }
.input-label { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
.composer-toolbar { margin-top: 8px; }
.attach { font-size: 13px; }
.selected-summary, .chat-notice { color: var(--muted); font-size: 13px; margin-bottom: 10px; }
.chat-notice a { margin-left: 6px; }
.input-hint { display: block; text-align: center; color: var(--muted); font-size: 12px; padding-top: 8px; }
.replying { color: var(--muted); display: flex; align-items: center; gap: 8px; }
.pulse { width: 7px; height: 7px; background: var(--accent); border-radius: 50%; animation: pulse 1.5s ease-in-out infinite; }
.older { display: block; margin: 0 auto 24px; }
.loading { color: var(--muted); text-align: center; }
@keyframes pulse { 50% { opacity: .3; } }
@media (prefers-reduced-motion: reduce) { .pulse { animation: none; } }
@media (max-width: 680px) { .agent-chat { height: calc(100dvh - 150px); min-height: 420px; } .message-body { max-width: 96%; } .chat-header { flex-wrap: wrap; } .transcript { padding-inline: 0; } .chat-composer { padding-inline: 12px; } }
</style>
