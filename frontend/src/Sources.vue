<script setup lang="ts">
import { computed, ref, onMounted, onUnmounted } from "vue";
import { api, settings, loadSettings, notify } from "./api";
import BulkSelect from "./BulkSelect.vue";

const channels = [
  ["newsnow", "NewsNow", "拉取所选平台的榜单，新账户默认选择知乎热榜。"],
  ["feed", "Feed", "拉取 RSS、Atom 或 JSON Feed。添加后会先验证地址和内容。"],
  ["opencli", "OpenCLI", "选择已授权的平台搜索和榜单。"],
] as const;
const ids = ref([...(settings.value?.effective.source_ids ?? [])]);
const available = computed(
  () =>
    settings.value?.sources.filter(
      (s) => s.enabled && s.authorized && !s.unavailable_reason,
    ) ?? [],
);
const availableIds = computed(() => new Set(available.value.map((s) => s.id)));
// 可保存个人偏好与设备当前能否执行分开判断。
const choices = computed(
  () =>
    settings.value?.sources.filter(
      (s) =>
        s.enabled &&
        (availableIds.value.has(s.id) ||
          (s.channel !== "opencli" &&
            s.unavailable_reason === "local_http_required")),
    ) ?? [],
);
const group = (channel: string) =>
  choices.value.filter((s) => s.channel === channel);
const savedIds = computed(
  () => new Set(settings.value?.effective.source_ids ?? []),
);
const search = ref("");
const unavailable = computed(() => {
  const listed = new Set(choices.value.map((s) => s.id));
  const options = new Map<
    string,
    { id: string; name: string; reason: string }
  >();
  const addOption = (id: string, name: string, reason: string) => {
    if (!listed.has(id)) options.set(id, { id, name, reason });
  };
  for (const s of settings.value?.sources ?? []) {
    if (s.channel !== "opencli" || savedIds.value.has(s.id))
      addOption(s.id, s.name, s.enabled ? "未授权" : "来源已停用");
  }
  for (const d of settings.value?.devices ?? []) {
    for (const [key, id] of Object.entries(d.source_ids)) {
      const reason = !settings.value?.server.platforms_enabled
        ? "服务已关闭"
        : !d.seen_at || Date.now() - Date.parse(d.seen_at) > 120000
          ? "设备离线"
          : !d.authorized.includes(key)
            ? "未授权"
            : d.login_status[key] === "not_logged_in"
              ? "未登录"
              : "状态待确认";
      addOption(id, key, d.name + " · " + d.id.slice(0, 6) + " · " + reason);
    }
  }
  for (const id of new Set([...savedIds.value, ...ids.value])) {
    if (!options.has(id))
      addOption(
        id,
        id.replace(/^device-[a-f0-9]{32}-/, ""),
        "已不在来源目录中",
      );
  }
  return [...options.values()].sort(
    (a, b) =>
      Number(savedIds.value.has(b.id)) - Number(savedIds.value.has(a.id)),
  );
});
const matches = computed(() =>
  unavailable.value.filter((s) =>
    (s.name + " " + s.reason)
      .toLowerCase()
      .includes(search.value.trim().toLowerCase()),
  ),
);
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
const valid = computed(() => {
  const allowed = new Set(choices.value.map((s) => s.id));
  const saved = new Set(settings.value?.effective.source_ids);
  return ids.value.every((id) => id && (allowed.has(id) || saved.has(id)));
});
async function save() {
  if (saving.value || !dirty.value || !valid.value) return;
  saving.value = true;
  try {
    await api("/me/preferences", "PUT", {
      ...settings.value!.effective,
      source_ids: ids.value,
    });
    await loadSettings();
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
</script>
<template>
  <div class="row heading">
    <h2>信息源</h2>
    <a href="#devices">设备与授权</a>
  </div>
  <div class="row bar source-bar">
    <strong>Workflow · 已选 {{ ids.length }}</strong>
    <BulkSelect
      scope="Workflow 全部可用来源"
      :items="available.map((s) => s.id)"
      :selected="ids"
      :busy="busy"
      @change="ids = $event.filter((id) => availableIds.has(id))"
    />
    <button :disabled="saving || !dirty || !valid" @click="save">
      {{ saving ? "保存中…" : dirty ? "保存选择" : "已保存" }}
    </button>
  </div>
  <p v-if="!valid" role="alert">请移除不可用或未授权的新增来源。</p>
  <p>
    勾选仅影响 Workflow。Agent 可使用已启用的公共来源、个人 Feed
    和已授权的设备能力。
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
        @change="ids = $event"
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
    <p
      v-if="
        group(channel).some(
          (s) => s.unavailable_reason === 'local_http_required',
        )
      "
    >
      可先勾选并保存。执行采集前请连接已授权设备。
    </p>
    <p v-if="!group(channel).length">
      暂无可选来源。<a v-if="channel === 'opencli'" href="#devices"
        >查看设备与授权</a
      >
    </p>
    <div class="choices">
      <div v-for="s in group(channel)" :key="s.id">
        <label
          ><input
            type="checkbox"
            v-model="ids"
            :value="s.id"
            :disabled="busy || saving"
          />{{ s.name }}</label
        >
        <template v-if="personal(s.id)">
          <small>已验证 · {{ personal(s.id)?.url }}</small>
          <button class="soft" :disabled="busy" @click="remove(s.id)">
            删除
          </button>
        </template>
      </div>
    </div>
  </section>
  <section v-if="unavailable.length" class="card channel">
    <div class="row">
      <h3>暂不可用，可取消选择</h3>
      <input
        v-model="search"
        type="search"
        placeholder="搜索来源或设备"
        aria-label="搜索暂不可用来源"
      />
    </div>
    <p>
      已保存的选项可取消或重新勾选，保存后生效。暂不可用的来源不会参与采集。
    </p>
    <div class="choices unavailable">
      <label v-for="s in matches" :key="s.id">
        <input
          type="checkbox"
          v-model="ids"
          :value="s.id"
          :disabled="
            busy || saving || (!savedIds.has(s.id) && !ids.includes(s.id))
          "
        />
        <span
          >{{ s.name }}<small>{{ s.reason }}</small></span
        >
      </label>
    </div>
    <p v-if="!matches.length">没有匹配的来源</p>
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
.channel {
  margin: 16px 0;
  overflow-wrap: anywhere;
}
.choices {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 200px), 1fr));
  gap: 8px;
  margin: 14px 0;
}
.choices label,
section > label {
  display: flex;
  align-items: center;
  gap: 9px;
  padding: 10px;
  border: 1px solid #dde6e4;
  border-radius: 9px;
  cursor: pointer;
  font-size: 14px;
}
.choices label:has(:checked) {
  background: #edf8f5;
  border-color: #88b8ad;
}
.choices input,
section > label input {
  width: 16px;
  height: 16px;
  flex: none;
  accent-color: #177663;
}
.unavailable {
  max-height: 420px;
  overflow: auto;
}
.choices label:has(:disabled) {
  cursor: not-allowed;
  color: var(--muted);
  background: #f6f7fb;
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
