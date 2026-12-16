<script setup lang="ts">
import { computed, ref, onMounted, onUnmounted, watch } from "vue";
import { api, settings, loadSettings, notify } from "./api";
import BulkSelect from "./BulkSelect.vue";

const channels = [
  ["newsnow", "NewsNow", "拉取所选平台的榜单，新账户默认选择知乎热榜。"],
  ["feed", "Feed", "拉取 RSS、Atom 或 JSON Feed。添加后会先验证地址和内容。"],
  ["opencli", "OpenCLI", "选择已授权的平台搜索和榜单，登录态由本机自动检测。"],
] as const;
const ids = ref([...(settings.value?.effective.source_ids ?? [])]);
const savedIds = computed(
  () => new Set(settings.value?.effective.source_ids ?? []),
);
const allSources = computed(() => settings.value?.sources ?? []);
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
const available = computed(() =>
  allSources.value.filter((s) => availableIds.value.has(s.id)),
);
const reasonLabels: Record<string, string> = {
  device_authorization_required: "需要连接本机客户端",
  disabled_by_server: "服务已停用",
  not_authorized: "等待授权",
  device_offline: "本机客户端离线",
  not_logged_in: "未登录",
  login_error: "登录检测失败",
  login_unknown: "登录状态待确认",
  status_stale: "状态待同步",
  local_http_required: "本机客户端未连接",
};
const sourceReason = (s: { unavailable_reason: string | null }) =>
  s.unavailable_reason
    ? (reasonLabels[s.unavailable_reason] ?? s.unavailable_reason)
    : "";
const personal = (id: string) => settings.value?.feeds.find((f) => f.id === id);
const busy = ref(false),
  name = ref(""),
  url = ref("");
let timer: number;
onMounted(() => {
  let polling = false;
  timer = window.setInterval(async () => {
    if (polling || busy.value || saving.value || document.hidden) return;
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
    const nextIds = [...(settings.value?.effective.source_ids ?? [])];
    const previousIds = previous ? previous.split("\u0000") : [];
    const wasClean =
      ids.value.length === previousIds.length &&
      ids.value.every((id) => previousIds.includes(id));
    if (wasClean) ids.value = nextIds;
  },
);
const dirty = computed(
  () =>
    ids.value.length !== savedIds.value.size ||
    ids.value.some((id) => !savedIds.value.has(id)),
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
const saving = ref(false);
const valid = computed(() =>
  ids.value.every((id) => availableIds.value.has(id) || savedIds.value.has(id)),
);
function setSelection(next: string[]) {
  ids.value = [...new Set(next)];
}
async function save() {
  if (saving.value || !dirty.value || !valid.value) return;
  saving.value = true;
  try {
    await api("/me/preferences", "PUT", {
      ...settings.value!.effective,
      source_ids: [...new Set(ids.value)],
    });
    await loadSettings();
    ids.value = [...(settings.value?.effective.source_ids ?? ids.value)];
    notify("Workflow 选择已保存");
  } finally {
    saving.value = false;
  }
}
function add() {
  return act(async () => {
    const feed = await api<{ id: string }>("/me/feeds", "POST", {
      name: name.value,
      url: url.value,
    });
    ids.value.push(feed.id);
    name.value = url.value = "";
    notify("Feed 验证通过，保存后加入 Workflow");
  });
}
function remove(id: string) {
  if (!window.confirm("确认删除该个人 Feed？")) return;
  return act(async () => {
    await api("/me/feeds/" + id.slice(9), "DELETE");
    ids.value = ids.value.filter((key) => key !== id);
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
  <div class="row bar source-bar">
    <strong>Workflow · 已选 {{ ids.length }}</strong>
    <BulkSelect
      scope="Workflow 全部可用来源"
      :items="available.map((s) => s.id)"
      :selected="ids"
      :busy="busy"
      @change="setSelection"
    />
    <button :disabled="saving || !dirty || !valid" @click="save">
      {{ saving ? "保存中…" : dirty ? "保存选择" : "已保存" }}
    </button>
  </div>
  <p v-if="!valid" role="alert">请移除不可用或未授权的新增来源。</p>
  <p>
    勾选仅影响 Workflow。Agent 可使用已启用的公共来源、个人 Feed
    和已授权的设备能力。已保存但暂时离线的来源会保留，恢复连接后自动生效。
  </p>
  <section
    v-for="[channel, title, help] in channels"
    :key="channel"
    class="card channel"
  >
    <div class="row">
      <h3>
        {{ title }}
        <small
          >{{ group(channel).filter((s) => ids.includes(s.id)).length }} /
          {{ group(channel).length }}</small
        >
      </h3>
      <BulkSelect
        :scope="title"
        :items="
          group(channel)
            .filter((s) => availableIds.has(s.id))
            .map((s) => s.id)
        "
        :selected="ids"
        :busy="busy"
        @change="setSelection"
      />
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
        :class="{ unavailable: !s.available, selected: ids.includes(s.id) }"
      >
        <label>
          <input
            type="checkbox"
            v-model="ids"
            :value="s.id"
            :disabled="
              busy ||
              saving ||
              (!s.available && !savedIds.has(s.id))
            "
          />
          <span class="source-name">{{ s.name }}</span>
        </label>
        <small v-if="!s.available" class="reason">
          {{ sourceReason(s) }}
          <template v-if="savedIds.has(s.id)"> · 已保留选择</template>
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
.bar {
  position: sticky;
  top: 0;
  background: var(--paper, #fff);
  padding: 12px 16px;
  z-index: 2;
  border-bottom: 1px solid #dce4e3;
  grid-template-columns: minmax(0, 1fr) auto auto;
  flex-wrap: nowrap;
}
.bar strong {
  min-width: 0;
}
.bar > button,
.bar :deep(.bulk-select) {
  width: max-content;
  max-width: 100%;
  flex: none;
  white-space: nowrap;
}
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
.source-card.unavailable {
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
@media (max-width: 680px) {
  .source-bar.bar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
  }
  .source-bar.bar > strong {
    flex: 1 1 100%;
  }
  .source-bar.bar > button {
    flex: 0 0 auto;
  }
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
