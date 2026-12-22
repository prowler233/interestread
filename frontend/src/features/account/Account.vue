<script setup lang="ts">
import { computed, reactive, ref, watch } from "vue";
import { Trash2, Check, KeyRound } from "@lucide/vue";
import { protocolLabel, protocolExamples } from "../../shared/llmProtocols";
import Recovery from "./Recovery.vue";
import {
  user,
  settings,
  api,
  notify,
  signedOut,
  loadSettings,
  type Key,
} from "../../api";
defineProps<{ tab: string; title: string }>();
const prefs = settings.value?.effective;
const mode = ref(prefs?.default_task_type),
  email = ref(prefs?.notification_email ?? "");
const saving = ref(false);
const analysisDefault = ref(prefs?.analysis_provider && prefs?.analysis_model ? JSON.stringify([prefs.analysis_provider, prefs.analysis_model]) : "");
const searchEnabled = ref(prefs?.search_enabled !== false);
const searchDefault = ref(prefs?.search_provider ?? '');
async function save() {
  saving.value = true;
  try {
    await api("/me/preferences", "PUT", {
      ...settings.value!.effective,
      default_task_type: mode.value,
      notification_email: email.value.trim() || null,
      search_provider: searchDefault.value || null,
      search_enabled: searchEnabled.value,
      analysis_provider: analysisDefault.value ? JSON.parse(analysisDefault.value)[0] : null,
      analysis_model: analysisDefault.value ? JSON.parse(analysisDefault.value)[1] : null,
    });
    await loadSettings();
    notify("个人设置已保存");
  } finally {
    saving.value = false;
  }
}
const purpose = ref<Key["purpose"]>("analysis"),
  secret = ref("");
const catalog = computed(() => settings.value?.server.llm);
const connections = computed(() => purpose.value === "analysis"
  ? catalog.value?.providers ?? []
  : catalog.value?.search.enabled
    ? (catalog.value.search.providers ?? [{ provider: catalog.value.search.provider, protocol: catalog.value.search.protocol || catalog.value.search.provider + "_search" }]).map(item => ({ ...item, models: [] as string[] }))
    : []);
const protocols = computed(() => [...new Set(connections.value.map(connection => connection.protocol))]);
const protocol = ref<string>(protocols.value[0] || "");
const providers = computed(() => connections.value.filter(connection => connection.protocol === protocol.value));
const provider = computed(() => {
  const candidates = providers.value;
  const preferred = candidates.find(item => item.provider === catalog.value?.default_provider);
  if (preferred) return preferred.provider;
  const active = candidates.filter(item => item.models.length);
  if (active.length === 1) return active[0].provider;
  return candidates.length === 1 ? candidates[0].provider : "";
});
watch(protocols, values => {
  if (!values.includes(protocol.value)) protocol.value = values[0] || "";
  secret.value = "";
});
watch(provider, () => { secret.value = ""; });
function keyLabel(key: Key) {
  const configured = catalog.value?.providers.find(connection => connection.provider === key.provider);
  return key.purpose === "analysis"
    ? `${configured ? protocolLabel(configured.protocol) + " · " : ""}${key.provider}`
    : protocolLabel(key.provider + "_search");
}
const keys = computed(() => settings.value?.server.credentials ?? []);
const savedSearchServices = computed(() => (catalog.value?.search.providers ?? []).filter(service => keys.value.some(key => key.purpose === 'search' && key.provider === service.provider)));
const savedModels = computed(() => (catalog.value?.providers ?? []).filter(service => keys.value.some(key => key.purpose === "analysis" && key.provider === service.provider)).flatMap(service => service.models.map(model => ({value: JSON.stringify([service.provider, model]), label: `${service.provider} / ${model}`}))));
const activeAnalysis = computed(() => {
  const selected = settings.value?.effective;
  return selected?.analysis_provider ? `${selected.analysis_provider} / ${selected.analysis_model}` : `服务端默认 · ${catalog.value?.default_provider ?? "未设置"}`;
});
const activeSearch = computed(() => {
  if (settings.value?.effective.search_enabled === false) return "联网搜索已关闭";
  if (!catalog.value?.search.enabled) return '搜索已被服务端关闭';
  const selected = settings.value?.effective.search_provider;
  const services = savedSearchServices.value;
  const service = selected ? services.find(item => item.provider === selected) : services.find(item => item.provider === catalog.value?.search.provider) ?? services[0];
  return service ? `当前新任务使用：${service.name}` : selected ? '所选搜索配置不可用，请保存对应密钥或重新选择' : '未启用搜索：请先添加搜索密钥';
});
const replacing = computed(() =>
  keys.value.some(
    (k) => k.purpose === purpose.value && k.provider === provider.value,
  ),
);
function keyPath(use: string, p: string) {
  return "/me/credentials/" + use + "/" + encodeURIComponent(p);
}
async function updateKeys() {
  settings.value!.server.credentials = await api<Key[]>("/me/credentials");
}
async function put() {
  if (replacing.value && !confirm("替换该用途下的现有密钥？")) return;
  saving.value = true;
  try {
    await api(keyPath(purpose.value, provider.value), "PUT", {
      api_key: secret.value,
    });
    await updateKeys();
    notify("密钥已保存");
  } finally {
    secret.value = "";
    saving.value = false;
  }
}
async function remove(key: Key) {
  if (!confirm("删除该密钥？依赖它的任务将无法继续调用。")) return;
  await api(keyPath(key.purpose, key.provider), "DELETE");
  await updateKeys();
  notify("密钥已删除");
}
const form = reactive({ old: "", next: "", repeat: "" });
async function change() {
  if (form.next !== form.repeat) throw Error("两次新密码输入不一致");
  if (form.next === form.old) throw Error("请使用不同的新密码");
  saving.value = true;
  try {
    await api("/me/password", "PUT", {
      current_password: form.old,
      new_password: form.next,
    });
    signedOut();
  } finally {
    saving.value = false;
  }
}
</script>
<template>
  <h2 class="heading">{{ title }}</h2>
  <form
    v-if="tab === 'preferences'"
    id="prefs"
    class="card"
    @submit.prevent="save"
  >
    <label
      >默认任务<select id="defaultMode" v-model="mode">
        <option value="agent">Agent 调查</option>
        <option value="workflow">Workflow 采集</option>
      </select></label
    >
    <p>Workflow 的主题、关键词和来源在<a href="#workflow/rules">采集设置</a>中管理。</p>
    <p>模型与联网搜索统一在<a href="#keys">AI 服务</a>中配置。</p>
    <label
      >通知邮箱<input
        id="email"
        type="email"
        v-model="email"
        maxlength="320"
        placeholder="留空清除"
    /></label>
    <p>Workflow 和 AI 调查结束后会发邮件。清空并保存即可停止接收。</p>
    <button :disabled="saving"><Check />保存设置</button>
  </form>
  <template v-else-if="tab === 'keys'">
    <form class="card" @submit.prevent="save">
      <h3>当前使用</h3>
      <label>分析模型<select v-model="analysisDefault">
        <option value="">使用服务端默认模型</option>
        <option v-if="analysisDefault && !savedModels.some(item => item.value === analysisDefault)" :value="analysisDefault" disabled>原配置不可用，请重新选择</option>
        <option v-for="item in savedModels" :key="item.value" :value="item.value">{{ item.label }}</option>
      </select></label>
      <label>联网搜索<select v-model="searchEnabled"><option :value="true">开启</option><option :value="false">关闭</option></select></label>
    <label>默认搜索服务<select v-model="searchDefault">
      <option value="">自动选择已保存的配置</option>
      <option v-if="searchDefault && !savedSearchServices.some(service => service.provider === searchDefault)" :value="searchDefault" disabled>原配置不可用，请重新选择</option>
      <option v-for="service in savedSearchServices" :key="service.provider" :value="service.provider">{{ service.name }}（已保存密钥）</option>
    </select></label>
    <p role="status">{{ activeSearch }}</p>
    <p>在下方添加连接并保存 Key。修改仅对新调查生效；调用失败不会自动切换到其他付费服务。</p>
      <p role="status">当前分析：{{ activeAnalysis }}</p>
      <p>已保存表示凭据已存储，当前使用表示新任务会选用；未执行真实调用验证。已有任务保留原配置。</p>
      <button :disabled="saving"><Check />保存为默认</button>
    </form>
    <div class="key-layout">
    <form id="keyForm" class="card" @submit.prevent="put">
      <h3>{{ replacing ? "更新密钥" : "添加密钥" }}</h3>
      <div class="fields">
        <label
          >用途<select
            v-model="purpose"
            @change="
              protocol = '';
              secret = '';
            "
          >
            <option value="analysis">分析</option>
            <option value="search">搜索</option>
          </select></label
        >
        <label>{{ purpose === 'search' ? '搜索服务商' : '接口协议' }}<select v-model="protocol" required :disabled="!protocols.length || saving">
          <option v-for="item in protocols" :key="item" :value="item">{{ protocolLabel(item) }}</option>
        </select></label>
      </div>
      <label
        >API Key<input
          id="secret"
          type="password"
          v-model="secret"
          autocomplete="off"
          required
          maxlength="8192"
          placeholder="输入新的密钥"
      /></label>
        <p>分析与搜索密钥分别保存。搜索可选择 Tavily、Exa、Brave、Serper 或博查，填写对应平台的 Key；不需要模型名称或分析接口地址。可分别保存多家服务的 Key，并在上方选择当前使用的搜索服务。</p>
      <p v-if="!protocols.length">当前用途尚未配置可用协议。</p>
      <p v-else-if="!provider" class="alert">该协议有多个接口，需先在服务器设置默认模型后保存密钥。</p>
      <button :disabled="!provider || !protocol || saving">
        <KeyRound />{{ replacing ? "替换" : "保存" }}密钥
      </button>
    </form>
    <section v-if="purpose === 'analysis'" class="card protocol-help" aria-label="常见 API 支持的接口协议">
      <h3>常见 API 支持什么协议？</h3>
      <table>
        <thead><tr><th scope="col">接口协议</th><th scope="col">常见 API</th></tr></thead>
        <tbody><tr v-for="example in protocolExamples" :key="example.protocol">
          <th scope="row">{{ protocolLabel(example.protocol) }}</th>
          <td><template v-for="(item, index) in example.apis" :key="item.name"><span v-if="index">、</span><a :href="item.url" target="_blank" rel="noopener noreferrer">{{ item.name }}</a></template></td>
        </tr></tbody>
      </table>
      <p>点击 API 名称查看官方说明。支持多种协议的 API，可按所用接口地址选择；Key 需与当前模型的接口地址对应。</p>
    </section>
    <section v-else class="card protocol-help" aria-label="搜索服务商配置帮助">
      <h3>搜索 API Key 去哪里获取？</h3>
      <p>注册对应服务商并创建 API Key，然后在左侧选择同一家服务商保存。</p>
      <p v-for="service in catalog?.search.providers || []" :key="service.provider">
        <a v-if="service.documentation" :href="service.documentation" target="_blank" rel="noopener noreferrer">{{ service.name }} 官方说明 ↗</a>
      </p>
      <p>部分搜索服务只提供链接和摘要；它们的摘要不会被当作已取得的网页全文。</p>
    </section>
    </div>
    <div id="saved" class="card">
      <h3>
        我的连接 · 已保存 <em>{{ keys.length }}</em>
      </h3>
      <p v-if="!keys.length">尚未配置密钥。</p>
      <div v-for="k in keys" :key="k.purpose + k.provider" class="item row">
        <b
          >{{ k.purpose === "analysis" ? "分析" : "搜索" }} ·
          {{ keyLabel(k) }}</b
        ><small>更新于 {{ new Date(k.updated_at).toLocaleDateString() }}</small>
        <button class="danger" @click="remove(k)"><Trash2 />删除</button>
      </div>
    </div>
  </template>
  <template v-else>
    <div class="card">
      <h3>{{ user?.username }}</h3>
      <p v-if="user">
        注册于 {{ new Date(user.created_at).toLocaleDateString() }}
      </p>
    </div>
    <Recovery binding />
    <form id="change" class="card" method="post" @submit.prevent="change">
      <h3>修改密码</h3>
      <label
        >当前密码<input
          v-model="form.old"
          type="password"
          id="old"
          autocomplete="current-password"
          minlength="8"
          maxlength="256"
          required
      /></label>
      <div class="fields">
        <label
          >新密码<input
            v-model="form.next"
            type="password"
            id="next"
            autocomplete="new-password"
            minlength="8"
            maxlength="256"
            placeholder="至少 8 个字符"
            required
        /></label>
        <label
          >确认密码<input
            v-model="form.repeat"
            type="password"
            id="repeat"
            autocomplete="new-password"
            minlength="8"
            maxlength="256"
            required
        /></label>
      </div>
      <p>修改后所有设备都需要重新登录。</p>
      <button :disabled="saving">修改密码并退出</button>
    </form>
  </template>
</template>

<style scoped>
.key-layout { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, .95fr); gap: 20px; align-items: start; }
.key-layout > .card { min-width: 0; }
.protocol-help table { width: 100%; border-collapse: collapse; font-size: 13px; }
.protocol-help th, .protocol-help td { padding: 12px 8px; border-bottom: 1px solid var(--line); text-align: left; vertical-align: top; overflow-wrap: anywhere; }
.protocol-help thead, .protocol-help p { color: var(--muted); }
.protocol-help tbody th { font-weight: 500; }
.protocol-help p { margin-top: 14px; font-size: 13px; }
@media (max-width: 1000px) { .key-layout { grid-template-columns: 1fr; } }
</style>
