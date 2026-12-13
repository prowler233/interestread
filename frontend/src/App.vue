<script setup lang="ts">
import { computed, onMounted, ref } from "vue";
import {
  LayoutDashboard,
  Newspaper,
  Orbit,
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
  notice,
  signedOut,
  api,
} from "./api";
import Login from "./Login.vue";
import Dashboard from "./Dashboard.vue";
import Library from "./Library.vue";
import Account from "./Account.vue";

const nav = [
  ["tasks", "工作台", LayoutDashboard],
  ["news", "资讯库", Newspaper],
  ["events", "事件追踪", Orbit],
  ["preferences", "个人设置", SlidersHorizontal],
  ["keys", "API 密钥", KeyRound],
  ["security", "账户安全", ShieldCheck],
] as const;
const hash = ref(location.hash.slice(1).split("/")[0]),
  menu = ref(false),
  ready = ref(false);
const tab = computed(() => nav.find((x) => x[0] === hash.value) ?? nav[0]);
window.addEventListener("hashchange", () => {
  hash.value = location.hash.slice(1).split("/")[0];
  menu.value = false;
  window.scrollTo(0, 0);
});
async function start() {
  await session();
  ready.value = true;
  if (user.value) await loadSettings();
}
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
  <Login v-else-if="!user" @entered="loadSettings" />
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
          <small v-if="i === 0 || i === 3">{{ i ? "管理" : "工作空间" }}</small>
          <a
            :href="'#' + key"
            :data-tab="key"
            :aria-current="tab[0] === key ? 'page' : undefined"
            @click="menu = false"
            ><component :is="icon" />{{ title }}</a
          >
        </template>
      </nav>
      <div class="profile">
        <b>{{ user.username[0]?.toUpperCase() }}</b
        ><a href="#security">{{ user.username }}</a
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
      <div class="crumb">个人空间 <span>/</span> {{ tab[1] }}</div>
      <div
        class="card"
        v-if="!settings && !['news', 'events', 'security'].includes(tab[0])"
      >
        正在读取个人配置
        <button class="soft" @click="loadSettings">重新加载</button>
      </div>
      <Dashboard v-else-if="tab[0] === 'tasks'" />
      <Library
        v-else-if="tab[0] === 'news' || tab[0] === 'events'"
        :key="tab[0]"
        :events="tab[0] === 'events'"
      />
      <Account v-else :key="tab[0]" :tab="tab[0]" :title="tab[1]" />
    </main>
  </div>
</template>
