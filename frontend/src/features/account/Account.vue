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
async function save() {
  saving.value = true;
  try {
    await api("/me/preferences", "PUT", {
      ...settings.value!.effective,
      default_task_type: mode.value,
      notification_email: email.value.trim() || null,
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
    ? [{ provider: catalog.value.search.provider, protocol: catalog.value.search.provider + "_search", models: [] }]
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
        <label>接口协议<select v-model="protocol" required :disabled="!protocols.length || saving">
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
      <p>选择接口协议并填写对应 API Key。分析与搜索密钥分别保存。</p>
      <p v-if="!protocols.length">当前用途尚未配置可用协议。</p>
      <p v-else-if="!provider" class="alert">该协议有多个接口，需先在服务器设置默认模型后保存密钥。</p>
      <button :disabled="!provider || !protocol || saving">
        <KeyRound />{{ replacing ? "替换" : "保存" }}密钥
      </button>
    </form>
    <section class="card protocol-help" aria-label="常见 API 支持的接口协议">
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
    </div>
    <div id="saved" class="card">
      <h3>
        已配置 <em>{{ keys.length }}</em>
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
