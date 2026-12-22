<script setup lang="ts">
import { computed, defineAsyncComponent, onMounted, ref, watch } from "vue";
import {
  LayoutDashboard,
  MessageSquare,
  Newspaper,
  Rss,
  SlidersHorizontal,
  KeyRound,
  ShieldCheck,
  LogOut,
  Layers,
  X,
  Menu,
} from "@lucide/vue";
import {
  user,
  session,
  settings,
  loadSettings,
  adminPage,
  security,
  loadSecurity,
  notice,
  requestFailure,
  notify,
  signedOut,
  api,
} from "./api";
import Login from "./features/account/Login.vue";
const Dashboard = defineAsyncComponent(() => import("./features/tasks/Dashboard.vue"));
const AgentChat = defineAsyncComponent(() => import("./features/analysis/AgentChat.vue"));
const Investigation = defineAsyncComponent(() => import("./features/analysis/Investigation.vue"));
const Library = defineAsyncComponent(() => import("./features/library/Library.vue"));
const WorkflowSettings = defineAsyncComponent(() => import("./features/workflow/WorkflowSettings.vue"));
const Account = defineAsyncComponent(() => import("./features/account/Account.vue"));
const Admin = defineAsyncComponent(() => import("./features/admin/Admin.vue"));

const nav = [
  ["tasks", "工作台", LayoutDashboard],
  ["agent", "Agent 对话", MessageSquare],
  ["news", "资讯库", Newspaper],
  ["workflow", "采集设置", Rss],
  ["preferences", "通用设置", SlidersHorizontal],
  ["keys", "API 密钥", KeyRound],
  ["security", "账户安全", ShieldCheck],
] as const;
function investigationId() {
  return /^#(?:agent|investigation)\/([a-f0-9-]{36})(?:\/(?:chat|report))?$/.exec(location.hash)?.[1];
}
const investigationView = ref<"chat" | "report" | undefined>(location.hash.endsWith("/chat") ? "chat" : location.hash.endsWith("/report") ? "report" : undefined);
function draftQuestion() {
  const value = /^#(?:tasks|agent)\/investigate\/(.+)$/.exec(location.hash)?.[1];
  try { return value ? decodeURIComponent(value).slice(0, 4000) : undefined; }
  catch { return undefined; }
}
const draft = ref(draftQuestion());
const taskRun = ref(/^#tasks\/run\/([a-f0-9-]{36})$/.exec(location.hash)?.[1]);
const libraryRun = ref(/^#news\/run\/([a-f0-9-]{36})$/.exec(location.hash)?.[1]);
const investigation = ref(investigationId());
const hash = ref(location.hash.slice(1).split("/")[0]),
  menu = ref(false),
  ready = ref(false);
const tab = computed(() => nav.find((x) => x[0] === (investigation.value ? "agent" : ["sources", "devices"].includes(hash.value) ? "workflow" : hash.value)) ?? nav[0]);
const workflowSection = ref<"rules" | "sources">(["#sources", "#devices"].includes(location.hash) || location.hash.startsWith("#workflow/sources") ? "sources" : "rules");
const pairing = ref(false);
window.addEventListener("hashchange", () => {
  workflowSection.value = ["#sources", "#devices"].includes(location.hash) || location.hash.startsWith("#workflow/sources") ? "sources" : "rules";
  draft.value = draftQuestion();
  taskRun.value = /^#tasks\/run\/([a-f0-9-]{36})$/.exec(location.hash)?.[1];
  libraryRun.value = /^#news\/run\/([a-f0-9-]{36})$/.exec(location.hash)?.[1];
  investigation.value = investigationId();
  investigationView.value = location.hash.endsWith("/chat") ? "chat" : location.hash.endsWith("/report") ? "report" : undefined;
  hash.value = location.hash.slice(1).split("/")[0];
  menu.value = false;
  window.scrollTo(0, 0);
});
async function start() {
  await session();
  ready.value = true;
}
async function approvePairing() {
  const matched = /^#device-pair\/([0-9a-f-]{36})\/([A-Za-z0-9_-]+)$/.exec(
    location.hash,
  );
  if (!matched || pairing.value || !user.value) return;
  pairing.value = true;
  try {
    await api("/device/pair/approve", "POST", {
      request_id: matched[1],
      secret: matched[2],
    });
    history.replaceState(null, "", "#workflow/sources");
    hash.value = "workflow";
    workflowSection.value = "sources";
    notify("已连接，可在采集来源中选择要使用的平台");
  } catch (error) {
    notify(
      error instanceof Error ? error.message : "本机客户端连接确认失败",
      true,
    );
  } finally {
    pairing.value = false;
  }
}
watch(user, async (identity) => {
  if (identity) {
    await approvePairing();
    await Promise.all([
      loadSecurity(),
      adminPage ? Promise.resolve() : loadSettings(),
    ]);
  }
});
async function logout() {
  await api("/auth/logout", "POST");
  signedOut();
}
onMounted(start);
</script>

<template>
  <div
    v-if="notice.text"
    class="toast"
    role="status"
    :class="{ error: notice.error }"
  >
    {{ notice.text
    }}<button class="icon" aria-label="关闭" @click="notice.text = ''">
      <X />
    </button>
    <details v-if="notice.error && requestFailure && notice.text.includes(requestFailure.message)" class="request-error-location">
      <summary>发生位置：{{ requestFailure.location }}</summary>
      <small v-if="requestFailure.requestId">请求编号：{{ requestFailure.requestId }}</small>
      <small v-if="requestFailure.traceId">Trace ID：{{ requestFailure.traceId }}</small>
    </details>
  </div>
  <div v-if="!ready" class="center">
    正在连接工作台… <button v-if="notice.error" @click="start">重试</button>
  </div>
  <Login v-else-if="!user" />
  <template v-else-if="adminPage">
    <Admin v-if="security?.is_admin" @logout="logout" />
    <div v-else class="center">
      <h2>{{ security ? "当前账户没有管理权限" : "正在确认管理权限" }}</h2>
      <p><a href="/">返回个人工作台</a></p>
      <button v-if="security" @click="logout">退出并切换账户</button>
      <button v-else @click="loadSecurity">重试</button>
    </div>
  </template>
  <div v-else class="shell">
    <div class="mobile">
      <button class="icon" aria-label="打开导航" @click="menu = true">
        <Menu /></button
      ><b>InterestRead</b>
    </div>
    <div v-if="menu" class="shade" @click="menu = false"></div>
    <aside :class="{ open: menu }">
      <a href="#tasks" class="brand"><Layers />InterestRead</a>
      <nav>
        <template v-for="[key, title, icon] in nav" :key="key">
          <small v-if="key === 'tasks' || key === 'workflow' || key === 'preferences'">{{ key === "tasks" ? "工作空间" : key === "workflow" ? "Workflow" : "账户设置" }}</small>
          <a
            :href="'#' + key"
            :data-tab="key"
            :aria-current="tab[0] === key ? 'page' : undefined"
            @click="menu = false"
            ><component :is="icon" />{{ title }}</a
          >
        </template>
        <a v-if="security?.is_admin" href="/admin"><ShieldCheck />管理后台</a>
      </nav>
      <div class="profile">
        <b>{{ user.username[0]?.toUpperCase() }}</b><a href="#security">{{
          user.username
        }}</a
        ><button
          id="exit"
          class="icon"
          aria-label="退出登录"
          title="退出登录"
          @click="logout"
        >
          <LogOut />
        </button>
      </div>
    </aside>
    <main id="workspace">
      <div class="crumb">
        个人空间 <span>/</span> {{ tab[1]
        }}<template v-if="investigation && investigationView === 'report'"><span>/</span>报告与来源</template>
      </div>
      <AgentChat v-if="investigation && investigationView !== 'report'" :key="'chat-' + investigation" :conversation-id="investigation" />
      <Investigation
        v-else-if="investigation"
        :key="investigation"
        :id="investigation"
        :initial-tab="investigationView"
      />
      <div
        class="card"
        v-else-if="
          !settings && !['news', 'security'].includes(tab[0])
        "
      >
        正在读取个人配置
        <button class="soft" @click="loadSettings">重新加载</button>
      </div>
      <AgentChat v-else-if="tab[0] === 'agent'" :key="draft || 'new-chat'" :initial-question="draft" />
      <WorkflowSettings v-else-if="tab[0] === 'workflow'" :section="workflowSection" />
      <Dashboard v-else-if="tab[0] === 'tasks'" :key="draft || taskRun || 'tasks'" :initial-question="draft" :initial-run-id="taskRun" />
      <Library
        v-else-if="tab[0] === 'news'"
        :key="libraryRun || hash"
        :run-id="libraryRun"
      />
      <Account v-else :key="tab[0]" :tab="tab[0]" :title="tab[1]" />
    </main>
  </div>
</template>
<style scoped>
.request-error-location { margin-top: .6rem; padding-top: .5rem; border-top: 1px solid currentColor; font-size: 12px; }
.request-error-location summary { cursor: pointer; }
.request-error-location small { display: block; overflow-wrap: anywhere; margin-top: .4rem; }
</style>
