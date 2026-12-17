<script setup lang="ts">
import { computed, ref, onMounted, onUnmounted, watch } from "vue";
import { api, settings, loadSettings, notify } from "../../api";
import BulkSelect from "../../shared/BulkSelect.vue";

const channels = [
  ["newsnow", "NewsNow", "拉取所选平台的榜单，新账户默认选择知乎热榜。"],
  ["feed", "Feed", "拉取 RSS、Atom 或 JSON Feed。添加后会先验证地址和内容。"],
  ["opencli", "OpenCLI", "选择已授权的平台搜索和榜单。未登录可尝试访客采集，返回范围由平台决定。"],
] as const;
const allSources = computed(() => settings.value?.sources ?? []);
const savedIds = computed(
  () => new Set(settings.value?.effective.source_ids ?? []),
);
const group = (channel: string) =>
  allSources.value.filter(
    (s) => s.channel === channel && (s.enabled || savedIds.value.has(s.id)),
  );
const availableIds = computed(
  () =>
    new Set(
      allSources.value
        .filter(
          (s) =>
            s.enabled &&
            s.authorized &&
            s.available !== false &&
            !s.unavailable_reason,
        )
        .map((s) => s.id),
    ),
);
const availableFor = (channel: string) =>
  group(channel)
    .filter((s) => availableIds.value.has(s.id))
    .map((s) => s.id);
const reasonLabels: Record<string, string> = {
  device_authorization_required: "需要连接本机客户端",
  disabled_by_server: "服务已停用",
  not_authorized: "等待授权",
  device_offline: "连接失败",
  connection_failed: "连接失败",
  not_logged_in: "未登录",
  login_error: "登录检测失败",
  login_unknown: "登录状态待确认",
  status_stale: "状态待同步",
  local_http_required: "本机客户端未连接",
};
const failureLabels: Record<string, string> = {
  heartbeat_expired: "未收到本机客户端心跳",
  legacy_authorization_missing: "旧客户端授权未同步，请重新连接客户端",
  login_status_expired: "登录检测结果未及时同步",
  login_required: "此命令要求登录",
  extension_disconnected: "浏览器扩展未连接",
  daemon_stopped: "OpenCLI 守护进程未运行",
  cli_missing: "未找到 OpenCLI",
  timeout: "OpenCLI 检测超时",
  invalid_response: "OpenCLI 返回格式异常",
  command_failed: "OpenCLI 检测命令执行失败",
  status_unknown: "OpenCLI 未能确认登录状态",
  no_login_probe: "该平台未提供可用的登录检测结果",
  catalog_failed: "OpenCLI 能力目录读取失败",
};
const sourceReason = (s: { unavailable_reason: string | null; failure_reason?: string | null }) =>
  s.unavailable_reason
    ? ((reasonLabels[s.unavailable_reason] ?? s.unavailable_reason) + (s.failure_reason ? "：" + (failureLabels[s.failure_reason] ?? s.failure_reason) : ""))
    : "";
function opencliStatus(source: (typeof allSources.value)[number]) {
  if (source.unavailable_reason === "not_logged_in") return "未登录";
  if (!source.available) return "未连接";
  return source.login_status === "not_logged_in" ? "未登录" : "已登录";
}
const personal = (id: string) => settings.value?.feeds.find((f) => f.id === id);
const busy = ref(false),
  name = ref(""),
  url = ref("");
const savingChannel = ref("");
const selections = ref<Record<string, string[]>>({
  newsnow: [],
  feed: [],
  opencli: [],
});
const savedFor = (channel: string) =>
  group(channel)
    .filter((s) => savedIds.value.has(s.id))
    .map((s) => s.id);
function sameSet(left: string[], right: string[]) {
  return left.length === right.length && left.every((id) => right.includes(id));
}
function initializeSelections() {
  const next: Record<string, string[]> = {};
  for (const [channel] of channels) next[channel] = savedFor(channel);
  selections.value = next;
}
initializeSelections();
let timer: number;
onMounted(() => {
  let polling = false;
  timer = window.setInterval(async () => {
    if (polling || busy.value || savingChannel.value || document.hidden) return;
    polling = true;
    try {
      await loadSettings();
    } catch {
      // 暂时断线时保留当前勾选，下次自动同步。
    } finally {
      polling = false;
    }
  }, 5000);
});
onUnmounted(() => clearInterval(timer));
watch(
  () => (settings.value?.effective.source_ids ?? []).join("\u0000"),
  (next, previous) => {
    const nextIds = next ? next.split("\u0000") : [];
    const previousIds = previous ? previous.split("\u0000") : [];
    for (const [channel] of channels) {
      const previousSaved = group(channel)
        .filter((s) => previousIds.includes(s.id))
        .map((s) => s.id);
      const nextSaved = group(channel)
        .filter((s) => nextIds.includes(s.id))
        .map((s) => s.id);
      if (sameSet(selections.value[channel] ?? [], previousSaved))
        selections.value[channel] = nextSaved;
    }
  },
);
async function act(fn: () => Promise<void>) {
  if (busy.value) return;
  busy.value = true;
  try {
    await fn();
    await loadSettings();
  } finally {
    busy.value = false;
  }
}
const dirtyFor = (channel: string) =>
  !sameSet(selections.value[channel] ?? [], savedFor(channel));
const validFor = (channel: string) =>
  (selections.value[channel] ?? []).every(
    (id) => availableIds.value.has(id) || savedIds.value.has(id),
  );
function toggleSource(channel: string, id: string) {
  if (!availableIds.value.has(id)) return;
  const selected = selections.value[channel] ?? [];
  selections.value[channel] = selected.includes(id)
    ? selected.filter((value) => value !== id)
    : [...selected, id];
}
function selectChannel(channel: string, next: string[]) {
  selections.value[channel] = [...new Set(next)];
}
async function saveChannel(channel: string, title: string) {
  if (
    savingChannel.value ||
    !dirtyFor(channel) ||
    !validFor(channel)
  )
    return;
  savingChannel.value = channel;
  try {
    const own = new Set(group(channel).map((s) => s.id));
    const others = [...savedIds.value].filter((id) => !own.has(id));
    const sourceIds = [
      ...new Set([...others, ...(selections.value[channel] ?? [])]),
    ];
    await api("/me/preferences", "PUT", {
      ...settings.value!.effective,
      hybrid_threshold: settings.value!.preferences.hybrid_threshold,
      source_ids: sourceIds,
    });
    await loadSettings();
    selections.value[channel] = savedFor(channel);
    notify(title + " 选择已保存");
  } finally {
    savingChannel.value = "";
  }
}
function add() {
  return act(async () => {
    const feed = await api<{ id: string }>("/me/feeds", "POST", {
      name: name.value,
      url: url.value,
    });
    selections.value.feed = [
      ...new Set([...(selections.value.feed ?? []), feed.id]),
    ];
    name.value = url.value = "";
    notify("Feed 验证通过，保存后加入 Workflow");
  });
}
function remove(id: string) {
  if (!window.confirm("确认删除该个人 Feed？")) return;
  return act(async () => {
    await api("/me/feeds/" + id.slice(9), "DELETE");
    selections.value.feed = (selections.value.feed ?? []).filter(
      (key) => key !== id,
    );
  });
}
const fresh = (seen: string | null | undefined) =>
  !!seen && Date.now() - Date.parse(seen) <= 120000;
const latestDevice = computed(
  () =>
    [...(settings.value?.devices ?? [])].sort(
      (a, b) => Date.parse(b.seen_at ?? "") - Date.parse(a.seen_at ?? ""),
    )[0],
);
const localOnline = computed(() =>
  (settings.value?.devices ?? []).some((d) => fresh(d.seen_at)),
);
const bridgeState = computed(() =>
  !localOnline.value
    ? "offline"
    : (latestDevice.value?.bridge ?? "unknown"),
);
const bridgeLabel = computed(
  () =>
    ({
      connected: "已连接",
      disconnected: "已连接 · 浏览器未连接",
      missing: "未安装",
      error: "检测失败",
      unknown: "状态待同步",
      offline: "未检测",
    })[bridgeState.value] ?? "状态未知",
);
const browserLabel = computed(
  () =>
    ({
      connected: "已连接",
      disconnected: "未连接",
      missing: "不可用",
      error: "不可用",
      unknown: "待同步",
      offline: "未连接",
    })[bridgeState.value] ?? "未知",
);
function selectedCount(channel: string) {
  const selected = new Set(selections.value[channel] ?? []);
  return group(channel).filter((s) => s.available && selected.has(s.id)).length;
}
</script>
<template>
  <div class="row heading">
    <h2>信息源</h2>
  </div>
  <div class="connection-strip" role="status" aria-label="本机连接状态">
    <span :class="{ on: localOnline }"
      ><b>本机客户端</b>{{ localOnline ? "在线" : "未连接" }}</span
    >
    <span :class="{ on: bridgeState === 'connected' }"
      ><b>OpenCLI</b>{{ bridgeLabel }}</span
    >
    <span :class="{ on: bridgeState === 'connected' }"
      ><b>浏览器</b>{{ browserLabel }}</span
    >
  </div>
  <p>
    勾选仅影响 Workflow。三个部分分别选择、分别保存，互不覆盖未保存的其他部分。
    Agent 可使用已启用的公共来源、个人 Feed 和已授权的设备能力。已保存但暂时离线的来源会保留，恢复连接后自动生效。
  </p>
  <section
    v-for="[channel, title, help] in channels"
    :key="channel"
    class="card channel"
  >
    <div class="row channel-head">
      <h3>
        {{ title }}
        <small>{{ selectedCount(channel) }} / {{ group(channel).length }}</small>
      </h3>
      <div class="channel-actions">
        <BulkSelect
          :scope="title"
          :items="availableFor(channel)"
          :selected="selections[channel] ?? []"
          :busy="busy || !!savingChannel"
          @change="selectChannel(channel, $event)"
        />
        <button
          class="soft"
          :disabled="
            savingChannel === channel ||
            !dirtyFor(channel) ||
            !validFor(channel)
          "
          @click="saveChannel(channel, title)"
        >
          {{
            savingChannel === channel
              ? "保存中…"
              : dirtyFor(channel)
                ? "保存" + title
                : title + "已保存"
          }}
        </button>
      </div>
    </div>
    <p>{{ help }}</p>
    <form v-if="channel === 'feed'" class="fields" @submit.prevent="add">
      <label
        >名称<input
          v-model.trim="name"
          required
          maxlength="64"
          placeholder="我的订阅"
      /></label>
      <label
        >公开订阅地址<input
          v-model.trim="url"
          type="url"
          required
          placeholder="https://example.org/feed"
      /></label>
      <button :disabled="busy || !name || !url">验证并添加</button>
      <small>请勿填写带访问密钥的地址。</small>
    </form>
    <p v-if="!validFor(channel)" role="alert">
      请移除不可用或未授权的新增来源后再保存 {{ title }}。
    </p>
    <p v-if="!group(channel).length">
      暂无可选来源。
      <template v-if="channel === 'opencli'"
        >启动本机客户端后会自动检测 OpenCLI 与各平台登录状态。</template
      >
    </p>
    <div class="choices">
      <div
        v-for="s in group(channel)"
        :key="s.id"
        class="source-card"
        :class="{
          unavailable: !s.available,
          muted: channel === 'opencli' ? opencliStatus(s) === '未连接' : !s.available,
          selected: !!s.available && (selections[channel] ?? []).includes(s.id),
        }"
      >
        <label>
          <input
            type="checkbox"
            :checked="!!s.available && (selections[channel] ?? []).includes(s.id)"
            @change="toggleSource(channel, s.id)"
            :value="s.id"
            :disabled="
              busy ||
              !!savingChannel ||
              !s.available
            "
          />
          <span class="source-name">{{ s.name }}</span>
        </label>
        <small
          v-if="channel === 'opencli'"
          :title="sourceReason(s) || (s.login_status === 'not_logged_in' ? '可以访客身份采集，结果由平台决定' : undefined)"
        >
          {{ opencliStatus(s) }}
        </small>
        <small v-else-if="!s.available" class="reason">
          {{ sourceReason(s) }}
        </small>
        <template v-if="personal(s.id)">
          <small class="feed-url">已验证 · {{ personal(s.id)?.url }}</small>
          <button class="soft" :disabled="busy" @click="remove(s.id)">
            删除
          </button>
        </template>
      </div>
    </div>
  </section>
</template>
<style scoped>
.connection-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 18px;
  padding: 10px 14px;
  margin: 8px 0 12px;
  border: 1px solid #dce4e3;
  border-radius: 10px;
  background: #f6f9f8;
  font-size: 13px;
  color: var(--muted, #64748b);
}
.connection-strip span {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.connection-strip span::before {
  content: "";
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: #c2cbd0;
}
.connection-strip span.on {
  color: #1d5d4d;
}
.connection-strip span.on::before {
  background: #1b9b7a;
}
.connection-strip b {
  font-weight: 600;
  color: var(--ink, #1f2937);
  margin-right: 2px;
}
.channel {
  margin: 16px 0;
  overflow-wrap: anywhere;
}
.channel-head {
  justify-content: space-between;
  align-items: center;
}
.channel-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}
.channel-actions button {
  width: max-content;
  max-width: 100%;
  white-space: nowrap;
}
.choices {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(min(100%, 200px), 1fr));
  grid-auto-rows: 1fr;
  gap: 10px;
  margin: 14px 0;
}
.source-card {
  display: flex;
  flex-direction: column;
  justify-content: center;
  gap: 6px;
  min-height: 74px;
  padding: 12px;
  border: 1px solid #dde6e4;
  border-radius: 10px;
  background: #fff;
  font-size: 14px;
  box-sizing: border-box;
}
.source-card > label {
  display: flex;
  align-items: center;
  gap: 9px;
  cursor: pointer;
}
.source-card.selected {
  background: #edf8f5;
  border-color: #88b8ad;
}
.source-card.muted {
  color: var(--muted, #64748b);
  background: #f6f7fb;
}
.source-card.unavailable > label {
  cursor: not-allowed;
}
.source-card input {
  width: 16px;
  height: 16px;
  flex: none;
  accent-color: #177663;
}
.source-name {
  min-width: 0;
  overflow-wrap: anywhere;
}
.source-card small {
  display: block;
  margin: 0;
  font-size: 12px;
  line-height: 1.4;
}
.reason {
  color: #64748b;
}
.feed-url {
  color: var(--muted, #64748b);
  overflow-wrap: anywhere;
}
.source-card > button {
  align-self: flex-start;
  padding: 2px 8px;
  font-size: 12px;
}
.row {
  flex-wrap: wrap;
  gap: 8px;
}
.row input {
  flex: 1;
  min-width: 145px;
}
.fields {
  align-items: end;
}
small {
  display: block;
  margin: 6px 0;
}
</style>
