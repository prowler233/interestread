<script setup lang="ts">
import { computed, defineAsyncComponent, onMounted, ref, watch } from "vue";
import {
  LayoutDashboard,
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
  notify,
  signedOut,
  api,
} from "./api";
import Login from "./features/account/Login.vue";
const Dashboard = defineAsyncComponent(() => import("./features/tasks/Dashboard.vue"));
const Investigation = defineAsyncComponent(() => import("./features/tasks/Investigation.vue"));
const Library = defineAsyncComponent(() => import("./features/library/Library.vue"));
const Sources = defineAsyncComponent(() => import("./features/sources/Sources.vue"));
const Account = defineAsyncComponent(() => import("./features/account/Account.vue"));
const Admin = defineAsyncComponent(() => import("./features/admin/Admin.vue"));

const nav = [
  ["tasks", "工作台", LayoutDashboard],
  ["news", "资讯库", Newspaper],
  ["sources", "信息源", Rss],
  ["preferences", "个人设置", SlidersHorizontal],
  ["keys", "API 密钥", KeyRound],
  ["security", "账户安全", ShieldCheck],
] as const;
function investigationId() {
  return /^#investigation\/([a-f0-9-]{36})$/.exec(location.hash)?.[1];
}
function draftQuestion() {
  const value = /^#tasks\/investigate\/(.+)$/.exec(location.hash)?.[1];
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
const tab = computed(() => nav.find((x) => x[0] === hash.value) ?? nav[0]);
const pairing = ref(false);
window.addEventListener("hashchange", () => {
  draft.value = draftQuestion();
  taskRun.value = /^#tasks\/run\/([a-f0-9-]{36})$/.exec(location.hash)?.[1];
  libraryRun.value = /^#news\/run\/([a-f0-9-]{36})$/.exec(location.hash)?.[1];
  investigation.value = investigationId();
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
    history.replaceState(null, "", "#sources");
    hash.value = "sources";
    notify("本机客户端已连接，浏览器与 OpenCLI 状态会自动同步");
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
        <template v-for="([key, title, icon], i) in nav" :key="key">
          <small v-if="i === 0 || i === 2">{{ i ? "管理" : "工作空间" }}</small>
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
        }}<template v-if="investigation"><span>/</span>调查详情</template>
      </div>
      <Investigation
        v-if="investigation"
        :key="investigation"
        :id="investigation"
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
      <Sources v-else-if="tab[0] === 'sources'" />
      <Dashboard v-else-if="tab[0] === 'tasks'" :key="draft || taskRun || 'tasks'" :initial-question="draft" :initial-run-id="taskRun" />
      <Library
        v-else-if="tab[0] === 'news'"
        :key="libraryRun || hash"
        :run-id="libraryRun"
        :events="false"
      />
      <Account v-else :key="tab[0]" :tab="tab[0]" :title="tab[1]" />
    </main>
  </div>
</template>
