<script setup lang="ts">
import { ref, onMounted, onUnmounted } from "vue";
import { api, settings, loadSettings, type Settings } from "./api";
import BulkSelect from "./BulkSelect.vue";

const busy = ref(false),
  device = ref(""),
  token = ref(""),
  filters = ref<Record<string, string>>({});
type Device = Settings["devices"][number];
function matches(d: Device) {
  const term = filters.value[d.id]?.trim().toLowerCase() ?? "";
  return d.capabilities.filter((key) => key.toLowerCase().includes(term));
}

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
let timer: number;
onMounted(() => {
  let polling = false;
  timer = window.setInterval(async () => {
    if (polling || busy.value || document.hidden) return;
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
function remove(id: string) {
  if (!window.confirm("解绑后设备令牌及所有授权立即失效。确认解绑？")) return;
  return act(async () => {
    await api("/me/devices/" + id, "DELETE");
    token.value = "";
  });
}
function authorize(d: Device, authorized: string[]) {
  return act(async () => {
    await api("/me/devices/" + d.id, "PUT", { authorized });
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
  <h2 class="heading">设备与授权</h2>
  <section class="card">
    <p>
      绑定后在本机启动终端输入设备令牌，等待自动同步。授权后可到
      <a href="#sources">信息源</a> 选择 Workflow 来源。
    </p>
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
    <div v-if="token" class="secret">
      设备令牌仅显示一次，请妥善保存。<code>{{ token }}</code>
      <button class="soft" @click="token = ''">关闭</button>
    </div>
    <details v-for="d in settings?.devices" :key="d.id">
      <summary>
        {{ d.name }} · {{ d.id.slice(0, 6) }} ·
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
        <button class="soft" :disabled="busy" @click="remove(d.id)">
          解绑设备
        </button>
      </div>
      <p>
        授权立即生效，允许 Agent
        使用。未登录请在本机浏览器登录，等待状态同步。灰色项目暂不可执行。
      </p>
      <p v-if="!matches(d).length">
        {{ d.capabilities.length ? "没有匹配的能力" : "等待设备同步能力" }}
      </p>
      <div class="caps" v-if="matches(d).length">
        <div class="cap head">
          <span>平台与命令</span><span>状态</span><span>授权</span>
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
          <button
            v-if="!d.usable?.includes(key) && d.authorized.includes(key)"
            class="link revoke"
            :disabled="busy"
            @click="toggleCapability(d, key)"
          >
            撤销已有授权
          </button>
        </div>
      </div>
    </details>
    <p v-if="!settings?.devices.length">
      尚未绑定设备。绑定后可在此管理平台授权。
    </p>
  </section>
</template>
<style scoped>
.cap input {
  width: 16px;
  height: 16px;
}
.caps {
  max-height: 410px;
  overflow: auto;
}
.cap {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 96px 64px;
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
    grid-template-columns: minmax(0, 1fr) 66px 44px;
    font-size: 12px;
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
