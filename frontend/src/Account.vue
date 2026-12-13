<script setup lang="ts">
import { computed, reactive, ref } from "vue";
import { Trash2, Check, KeyRound } from "@lucide/vue";
import {
  user,
  settings,
  api,
  notify,
  signedOut,
  loadSettings,
  type Key,
} from "./api";
defineProps<{ tab: string; title: string }>();
const prefs = settings.value?.effective;
const mode = ref(prefs?.default_task_type),
  include = ref(prefs?.keyword.include.join("\n")),
  exclude = ref(prefs?.keyword.exclude.join("\n"));
const ids = ref([...(prefs?.source_ids ?? [])]),
  email = ref(prefs?.notification_email ?? "");
const sources =
  settings.value?.sources.filter(
    (s) => s.enabled && s.authorized && !s.unavailable_reason,
  ) ?? [];
const unavailable = computed(() =>
  ids.value.filter((id) => !sources.some((s) => s.id === id)),
);
const words = (s = "") =>
  s
    .split(/\r?\n/)
    .map((x) => x.trim())
    .filter(Boolean);
const saving = ref(false);
async function save() {
  saving.value = true;
  try {
    await api("/me/preferences", "PUT", {
      default_task_type: mode.value,
      source_ids: ids.value,
      keyword: { include: words(include.value), exclude: words(exclude.value) },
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
const catalog = settings.value?.server.llm;
const providers = computed(() =>
  !catalog
    ? []
    : purpose.value === "analysis"
      ? catalog.providers.map((p) => p.provider)
      : catalog.search.enabled
        ? [catalog.search.provider]
        : [],
);
const provider = ref(providers.value[0]);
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
    <div class="row">
      <h3>Workflow 资讯来源</h3>
      <small>已选 {{ ids.length }} 项</small>
    </div>
    <p>仅影响固定采集任务，不改变 Agent 可使用的来源。</p>
    <div id="sources">
      <label v-for="s in sources" :key="s.id"
        ><input type="checkbox" :value="s.id" v-model="ids" />{{ s.name }}
        <small>{{ s.channel }}</small></label
      >
      <label v-for="id in unavailable" :key="id"
        ><input type="checkbox" :value="id" v-model="ids" />{{
          id
        }}（不可用，可取消）</label
      >
      <p v-if="!sources.length">当前没有已授权的可用来源。</p>
    </div>
    <div class="fields">
      <label
        >包含关键词<textarea
          v-model="include"
          rows="3"
          placeholder="每行一条"
        />
      </label>
      <label
        >排除关键词<textarea
          v-model="exclude"
          rows="3"
          placeholder="每行一条"
        />
      </label>
    </div>
    <label
      >通知邮箱<input
        id="email"
        type="email"
        v-model="email"
        maxlength="320"
        placeholder="留空清除"
    /></label>
    <p>仅保存收件地址，邮件投递尚未开放。</p>
    <button :disabled="saving"><Check />保存设置</button>
  </form>
  <template v-else-if="tab === 'keys'">
    <form id="keyForm" class="card" @submit.prevent="put">
      <h3>{{ replacing ? "更新密钥" : "添加密钥" }}</h3>
      <div class="fields">
        <label
          >用途<select
            v-model="purpose"
            @change="
              provider = providers[0];
              secret = '';
            "
          >
            <option value="analysis">分析</option>
            <option value="search">搜索</option>
          </select></label
        >
        <label
          >服务商<select v-model="provider" required @change="secret = ''">
            <option v-for="p in providers" :key="p">{{ p }}</option>
          </select></label
        >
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
      <p>分析和搜索分别加密保存。创建调查任务时可选择模型。</p>
      <button :disabled="!provider || saving">
        <KeyRound />{{ replacing ? "替换" : "保存" }}密钥
      </button>
    </form>
    <div id="saved" class="card">
      <h3>
        已配置 <em>{{ keys.length }}</em>
      </h3>
      <p v-if="!keys.length">尚未配置密钥。</p>
      <div v-for="k in keys" :key="k.purpose + k.provider" class="item row">
        <b
          >{{ k.purpose === "analysis" ? "分析" : "搜索" }} ·
          {{ k.provider }}</b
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
    <form id="change" class="card" method="post" @submit.prevent="change">
      <h3>修改密码</h3>
      <label
        >当前密码<input
          v-model="form.old"
          type="password"
          id="old"
          autocomplete="current-password"
          minlength="12"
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
            minlength="12"
            maxlength="256"
            placeholder="至少 12 个字符"
            required
        /></label>
        <label
          >确认密码<input
            v-model="form.repeat"
            type="password"
            id="repeat"
            autocomplete="new-password"
            minlength="12"
            maxlength="256"
            required
        /></label>
      </div>
      <p>修改后所有设备都需要重新登录。</p>
      <button :disabled="saving">修改密码并退出</button>
    </form>
  </template>
</template>
