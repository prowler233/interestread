<script setup lang="ts">
import { computed, ref, onMounted, onUnmounted } from "vue";
import { api, settings, loadSettings, notify, type Settings } from "./api";
import BulkSelect from "./BulkSelect.vue";

const channels = [
  ["newsnow", "NewsNow", "拉取所选平台的榜单，新账户默认选择知乎热榜。"],
  ["feed", "Feed", "拉取 RSS、Atom 或 JSON Feed。添加后会先验证地址和内容。"],
  [
    "opencli",
    "OpenCLI",
    "从已授权的本机能力中选择。搜索使用个人设置中的包含关键词。",
  ],
] as const;
const ids = ref([...(settings.value?.effective.source_ids ?? [])]);
const available = computed(
  () =>
    settings.value?.sources.filter(
      (s) => s.enabled && s.authorized && !s.unavailable_reason,
    ) ?? [],
);
const availableIds = computed(() => new Set(available.value.map((s) => s.id)));
const group = (channel: string) =>
  available.value.filter((s) => s.channel === channel);
const listedSources = (channel: string) =>
  settings.value?.sources.filter((s) => s.channel === channel && s.enabled) ??
  [];
const missing = computed(() => {
  const listed = new Set(available.value.map((s) => s.id));
  for (const d of settings.value?.devices ?? [])
    for (const id of Object.values(d.source_ids ?? {})) listed.add(id);
  return ids.value.filter((id) => !listed.has(id));
});
const personal = (id: string) => settings.value?.feeds.find((f) => f.id === id);
const busy = ref(false),
  name = ref(""),
  url = ref(""),
  device = ref(""),
  token = ref(""),
  filters = ref<Record<string, string>>({});
type Device = Settings["devices"][number];
function matches(d: Device) {
  const term = filters.value[d.id]?.trim().toLowerCase() ?? "";
  return d.capabilities.filter((key) => key.toLowerCase().includes(term));
}
const origin = location.origin;
const stateLabels: Record<string, string> = {
  connected: "OpenCLI 已连接 · 浏览器已连接",
  disconnected: "OpenCLI 已连接 · 浏览器未连接",
  missing: "未安装 OpenCLI",
  logged_in: "已登录",
  public: "公开读取",
  not_logged_in: "未登录",
  unknown: "登录状态未知",
  error: "检测失败",
};
function stateOf(d: Device, key: string) {
  if (!d.checked_at) return "待检测";
  if (!d.seen_at || Date.now() - Date.parse(d.seen_at) > 120000)
    return "设备离线";
  if (Date.now() - Date.parse(d.checked_at) > 240000) return "检测已过期";
  if (d.source_ids[key] && !settings.value?.server.platforms_enabled)
    return "服务已关闭";
  return stateLabels[d.login_status?.[key] ?? "unknown"];
}
const availableKeys = (d: Device) =>
  matches(d).filter((k) => d.usable?.includes(k));
const workflowKeys = (d: Device) =>
  availableKeys(d)
    .filter((k) => d.authorized.includes(k))
    .map((k) => d.source_ids[k])
    .filter(Boolean);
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
    JSON.stringify(ids.value) !==
    JSON.stringify(settings.value?.effective.source_ids),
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
  const allowed = availableIds.value;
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
    if (
      settings.value?.devices.some((d) =>
        d.usable.some(
          (k) =>
            ["fetch_url", "http_collect"].includes(k) &&
            d.authorized.includes(k),
        ),
      )
    )
      ids.value.push(feed.id);
    name.value = url.value = "";
    notify("Feed 验证通过，授权本机采集后可用于 Workflow");
  });
}
function bind() {
  return act(async () => {
    token.value = (
      await api<{ token: string }>("/me/devices", "POST", {
        name: device.value,
      })
    ).token;
    device.value = "";
  });
}
function remove(id: string, isDevice = false) {
  if (
    !window.confirm(
      isDevice
        ? "解绑后该设备令牌及所有授权立即失效。确认解绑？"
        : "确认删除该个人 Feed？",
    )
  )
    return;
  return act(async () => {
    await api(
      isDevice ? "/me/devices/" + id : "/me/feeds/" + id.slice(9),
      "DELETE",
    );
    if (isDevice) token.value = "";
    ids.value = ids.value.filter((key) =>
      isDevice
        ? !key.startsWith("device-" + id.replaceAll("-", "") + "-")
        : key !== id,
    );
  });
}
function authorize(d: Device, authorized: string[]) {
  return act(async () => {
    await api("/me/devices/" + d.id, "PUT", { authorized });
    const prefix = "device-" + d.id.replaceAll("-", "") + "-";
    const removed = new Set(
      d.authorized
        .filter((key) => !authorized.includes(key))
        .map((key) => prefix + key.replace(" ", ".")),
    );
    ids.value = ids.value.filter((id) => !removed.has(id));
  });
}
function toggleCapability(d: Device, key: string) {
  return authorize(
    d,
    d.authorized.includes(key)
      ? d.authorized.filter((k) => k !== key)
      : [...d.authorized, key],
  );
}
</script>
<template>
  <h2 class="heading">信息源</h2>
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
        v-if="channel !== 'opencli'"
        :scope="title"
        :items="group(channel).map((s) => s.id)"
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
    <template v-if="channel === 'opencli'">
      <form class="row" @submit.prevent="bind">
        <input
          v-model.trim="device"
          aria-label="设备名称"
          placeholder="设备名称"
          required
          maxlength="64"
        />
        <button :disabled="busy || !device || !!token">绑定设备</button>
      </form>
      <p>
        同机运行 <code>./start</code> 会自动检测当前环境的 OpenCLI。
        在启动终端输入设备令牌后自动同步，授权所需能力。每 90 秒检查登录状态，每
        10 分钟更新目录。
      </p>
      <p>
        仅当设备与服务分开运行时，在安装了 OpenCLI 的设备上执行
        <code>uv run python -m src.local_worker {{ origin }}</code
        >。
      </p>
      <div v-if="token" class="secret">
        设备令牌仅显示一次，请妥善保存。<code>{{ token }}</code>
        <button class="soft" @click="token = ''">关闭</button>
      </div>
      <details v-for="d in settings?.devices" :key="d.id">
        <summary>
          {{ d.name }} ·
          {{
            d.seen_at && Date.now() - Date.parse(d.seen_at) > 120000
              ? "设备离线"
              : (stateLabels[d.bridge ?? ""] ?? "等待连接检测")
          }}
          · 已授权 {{ d.authorized.length }} / {{ d.capabilities.length }} ·
          {{
            d.seen_at
              ? "最近连接 " + new Date(d.seen_at).toLocaleString()
              : "等待连接"
          }}
        </summary>
        <div class="row">
          <input
            v-model="filters[d.id]"
            placeholder="搜索平台或命令"
            aria-label="筛选能力"
          />
          <BulkSelect
            :scope="d.name"
            :items="availableKeys(d)"
            :selected="d.authorized"
            :busy="busy"
            grant
            :filtered="!!filters[d.id]?.trim()"
            @change="authorize(d, $event)"
          />
          <button class="soft" :disabled="busy" @click="remove(d.id, true)">
            解绑设备
          </button>
        </div>
        <p>
          授权立即生效，允许 Agent 使用。勾选 Workflow
          后需保存选择。未登录请在本机浏览器登录，等待状态同步。灰色项目暂不可执行。
        </p>
        <p v-if="!matches(d).length">
          {{ d.capabilities.length ? "没有匹配的能力" : "等待设备同步能力" }}
        </p>
        <div class="row">
          <span
            >当前筛选可用 {{ availableKeys(d).length }} /
            {{ matches(d).length }}</span
          >
          <BulkSelect
            :scope="d.name + ' Workflow'"
            :items="workflowKeys(d)"
            :selected="ids"
            :busy="busy"
            @change="ids = $event"
          />
        </div>
        <div class="caps" v-if="matches(d).length">
          <div class="cap head">
            <span>平台与命令</span><span>状态</span><span>授权</span
            ><span>Workflow</span>
          </div>
          <div
            class="cap"
            v-for="key in matches(d)"
            :key="key"
            :class="{ locked: !d.usable?.includes(key) }"
          >
            <span>{{ key }}</span>
            <span>{{ stateOf(d, key) }}</span>
            <input
              type="checkbox"
              :aria-label="key + ' 授权'"
              :disabled="busy || !d.usable?.includes(key)"
              :checked="d.authorized.includes(key)"
              @click.prevent="toggleCapability(d, key)"
            />
            <input
              type="checkbox"
              v-if="d.source_ids[key]"
              :aria-label="key + ' Workflow'"
              :disabled="
                busy || !d.usable?.includes(key) || !d.authorized.includes(key)
              "
              v-model="ids"
              :value="d.source_ids?.[key]"
            />
            <button
              v-if="!d.usable?.includes(key) && d.authorized.includes(key)"
              class="link revoke"
              :disabled="busy"
              @click="toggleCapability(d, key)"
            >
              撤销已有授权
            </button>
            <button
              v-if="
                !d.usable?.includes(key) && ids.includes(d.source_ids?.[key])
              "
              class="link revoke"
              :disabled="busy"
              @click="ids = ids.filter((id) => id !== d.source_ids[key])"
            >
              移出 Workflow
            </button>
          </div>
        </div>
      </details>
      <p v-if="!settings?.devices.length">
        尚未绑定设备。绑定后在这里统一管理平台授权和采集选择。
      </p>
    </template>
    <div class="choices" v-if="channel !== 'opencli'">
      <div v-for="s in listedSources(channel)" :key="s.id">
        <label
          ><input
            type="checkbox"
            v-model="ids"
            :value="s.id"
            :disabled="busy || !s.authorized || !!s.unavailable_reason"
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
    <p
      v-if="
        listedSources(channel).some(
          (s) => s.unavailable_reason === 'local_http_required',
        )
      "
    >
      请连接本机设备并授权 http_collect 或 fetch_url。
    </p>
  </section>
  <section v-if="missing.length" class="card">
    <h3>暂不可用，可取消选择</h3>
    <label v-for="id in missing" :key="id"
      ><input type="checkbox" v-model="ids" :value="id" />{{ id }}</label
    >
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
.caps {
  max-height: 410px;
  overflow: auto;
}
.cap {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 96px 48px 80px;
  align-items: center;
  padding: 10px 4px;
  border-bottom: 1px solid #e6e9ef;
  font-size: 14px;
}
.cap input {
  justify-self: center;
}
.cap span:nth-child(n + 3) {
  text-align: center;
}
.cap.locked {
  color: #717988;
  background: #f4f5f8;
}
.cap.head {
  font-weight: 600;
  background: #f5f6fb;
  position: sticky;
  top: 0;
  z-index: 1;
}
.revoke {
  grid-column: 1/-1;
  justify-self: start;
}
@media (max-width: 580px) {
  .cap {
    grid-template-columns: minmax(0, 1fr) 66px 34px 58px;
    font-size: 12px;
  }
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
summary {
  cursor: pointer;
  padding: 12px 0;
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
.secret {
  padding: 14px;
  background: #fff5db;
}
.secret code,
small {
  display: block;
  margin: 6px 0;
}
</style>
