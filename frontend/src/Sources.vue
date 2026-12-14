<script setup lang="ts">
import { computed, ref } from "vue";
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
const group = (channel: string) =>
  available.value.filter((s) => s.channel === channel);
const missing = computed(() =>
  ids.value.filter((id) => !available.value.some((s) => s.id === id)),
);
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
function save() {
  return act(async () => {
    await api("/me/preferences", "PUT", {
      ...settings.value!.effective,
      source_ids: ids.value,
    });
    notify("Workflow 选择已保存");
  });
}
function add() {
  return act(async () => {
    const feed = await api<{ id: string }>("/me/feeds", "POST", {
      name: name.value,
      url: url.value,
    });
    ids.value.push(feed.id);
    name.value = url.value = "";
    notify("验证通过，保存选择后加入 Workflow");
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
  <div class="row bar">
    <strong>Workflow · 已选 {{ ids.length }} / 200</strong>
    <BulkSelect
      scope="Workflow 全部可用来源"
      :items="available.map((s) => s.id)"
      :selected="ids"
      :busy="busy"
      @change="ids = $event"
    />
    <button :disabled="busy || !dirty || ids.length > 200" @click="save">
      {{ dirty ? "保存选择" : "已保存" }}
    </button>
  </div>
  <p v-if="ids.length > 200" role="alert">
    最多可保存 200 个来源，请取消 {{ ids.length - 200 }} 项后再保存。
  </p>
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
        <button
          class="soft"
          type="button"
          :disabled="busy"
          @click="act(async () => {})"
        >
          刷新设备
        </button>
      </form>
      <p>
        同机运行 <code>./start</code> 会自动检测当前环境的 OpenCLI。
        在启动终端输入设备令牌后刷新设备，授权所需能力。连接后每 10 分钟同步。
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
          {{ d.name }} · 已授权 {{ d.authorized.length }} /
          {{ d.capabilities.length }} ·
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
            :items="matches(d)"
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
          授权立即生效，允许 Agent 和 Workflow
          调用。平台登录、参数和结果格式仍需执行时验证。
        </p>
        <p v-if="!matches(d).length">
          {{ d.capabilities.length ? "没有匹配的能力" : "等待设备同步能力" }}
        </p>
        <div class="choices caps">
          <label v-for="key in matches(d)" :key="key">
            <input
              type="checkbox"
              :disabled="busy"
              :checked="d.authorized.includes(key)"
              @click.prevent="toggleCapability(d, key)"
            />{{ key }}
          </label>
        </div>
      </details>
      <div class="row">
        <h4>Workflow 可选能力</h4>
        <BulkSelect
          scope="OpenCLI Workflow"
          :items="group(channel).map((s) => s.id)"
          :selected="ids"
          :busy="busy"
          @change="ids = $event"
        />
      </div>
    </template>
    <div class="choices">
      <div v-for="s in group(channel)" :key="s.id">
        <label
          ><input
            type="checkbox"
            v-model="ids"
            :value="s.id"
            :disabled="busy"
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
    <p v-if="!group(channel).length">暂无可用来源</p>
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
  max-height: 280px;
  overflow: auto;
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
