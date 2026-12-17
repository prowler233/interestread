<script setup lang="ts">
import { ref, onMounted } from "vue";
import { ShieldCheck, LogOut, RefreshCw, Search } from "@lucide/vue";
import { api, notify, date, user, type Page } from "../../api";
import Pager from "../../shared/Pager.vue";
import Modal from "../../shared/Modal.vue";
defineEmits(["logout"]);
type Account = {
  id: string;
  username: string;
  is_admin: boolean;
  disabled_at: string | null;
  verified: boolean;
  active_limit: number | null;
  daily_limit: number | null;
  created_at: string;
};
type Overview = Page<Account> & {
  accounts: number;
  enabled: number;
  signed_in: number;
  registration_enabled: boolean;
  can_open: boolean;
  active_limit: number;
  daily_limit: number;
  runs: Record<string, number>;
  audit: {
    id: string;
    actor: string;
    action: string;
    target: string;
    occurred_at: string;
  }[];
  recent: {
    id: string;
    username: string | null;
    status: string;
    started_at: string;
  }[];
};
const data = ref<Overview>(),
  busy = ref(false),
  query = ref(""),
  term = ref(""),
  offset = ref(0),
  limit = 15;
const selected = ref<Account>(),
  active = ref<number | string>(""),
  daily = ref<number | string>("");
const tab = ref("用户管理");
const labels: Record<string, string> = {
  grant: "授予管理权限",
  demote: "撤销管理权限",
  enable: "启用",
  disable: "停用",
  logout: "撤销会话",
  recovery: "申请重置邮件",
  quota: "修改额度",
  open: "开放注册",
  close: "暂停注册",
  running: "执行中",
  queued: "排队中",
  success: "成功",
  failed: "失败",
  partial: "部分完成",
  cancelled: "已取消",
};
async function refresh(start = offset.value) {
  if (busy.value) return;
  busy.value = true;
  try {
    data.value = await api<Overview>(
      "/admin/overview?limit=" +
        limit +
        "&offset=" +
        start +
        "&q=" +
        encodeURIComponent(term.value),
    );
    offset.value = start;
  } finally {
    busy.value = false;
  }
}
function edit(account: Account) {
  selected.value = account;
  active.value = account.active_limit ?? "";
  daily.value = account.daily_limit ?? "";
}
async function control(account: Account, action: string) {
  if (busy.value) return;
  if (
    action !== "quota" &&
    !confirm(
      "确认对 " +
        account.username +
        " 执行「" +
        labels[action] +
        "」？" +
        (action === "disable"
          ? "现有会话将失效，已提交任务不会自动取消。"
          : ""),
    )
  )
    return;
  busy.value = true;
  try {
    await api(
      "/admin/users/" + account.id + "/" + action,
      "POST",
      action === "quota"
        ? {
            active_limit: active.value || null,
            daily_limit: daily.value || null,
          }
        : undefined,
    );
    selected.value = undefined;
    notify("操作已完成");
  } finally {
    busy.value = false;
  }
  await refresh();
}
async function changeRegistration() {
  if (!data.value || busy.value) return;
  const enabled = !data.value.registration_enabled;
  if (!confirm(enabled ? "允许新用户注册？" : "暂停注册？已注册账户仍可登录。"))
    return;
  busy.value = true;
  try {
    await api("/admin/registration", "PUT", { enabled });
  } finally {
    busy.value = false;
  }
  await refresh();
}
onMounted(() => refresh());
</script>
<template>
  <section class="admin">
    <header class="row">
      <div class="brand"><ShieldCheck />InterestRead <em>管理后台</em></div>
      <div class="flex">
        <a href="/">个人工作台</a><span>{{ user?.username }}</span
        ><button
          class="icon"
          title="退出"
          aria-label="退出"
          @click="$emit('logout')"
        >
          <LogOut />
        </button>
      </div>
    </header>
    <div class="row heading">
      <h2>平台概览</h2>
      <button class="soft" @click="refresh()" :disabled="busy">
        <RefreshCw />刷新
      </button>
    </div>
    <template v-if="data">
      <div class="metrics">
        <article class="card">
          <small>启用账户 / 全部</small
          ><b
            >{{ data.enabled }} <em>/ {{ data.accounts }}</em></b
          ><small>持有有效会话 {{ data.signed_in }} 人</small>
        </article>
        <article class="card">
          <small>执行中 / 排队中</small
          ><b
            >{{ data.runs.running || 0 }}
            <em>/ {{ data.runs.queued || 0 }}</em></b
          ><small>累计失败 {{ data.runs.failed || 0 }} 项</small>
        </article>
        <article class="card">
          <small>新用户注册</small
          ><b>{{ data.registration_enabled ? "已开放" : "已关闭" }}</b>
          <button
            class="link"
            v-if="data.can_open"
            @click="changeRegistration"
            :disabled="busy"
          >
            {{
              data.registration_enabled ? "暂停注册" : "开放注册"
            }}</button><small v-else>服务器未允许注册</small>
        </article>
      </div>
      <nav class="flex">
        <button
          v-for="name in ['用户管理', '任务监控', '操作记录']"
          :key="name"
          :class="tab === name ? '' : 'soft'"
          @click="tab = name"
        >
          {{ name }}
        </button>
      </nav>
      <div class="card" v-if="tab === '用户管理'">
        <form
          class="flex"
          @submit.prevent="
            term = query.trim();
            refresh(0);
          "
        >
          <input
            v-model="query"
            type="search"
            placeholder="按用户名搜索"
            aria-label="用户名"
            maxlength="64"
          /><button :disabled="busy"><Search />搜索</button>
        </form>
        <p>
          默认额度 · 同时 {{ data.active_limit }} 项 / 每日
          {{ data.daily_limit }} 项
        </p>
        <div class="row item" v-for="a in data.items" :key="a.id">
          <div>
            <strong>{{ a.username }}</strong>
            <span
              :class="[
                'badge',
                a.disabled_at ? 'failed' : a.is_admin ? 'running' : 'success',
              ]"
              >{{
                a.disabled_at ? "已停用" : a.is_admin ? "管理员" : "普通用户"
              }}</span
            >
            <small
              >{{ new Date(a.created_at).toLocaleDateString() }} 注册 ·
              {{ a.verified ? "已验证邮箱" : "未绑定邮箱" }}</small
            >
          </div>
          <small
            >同时 {{ a.active_limit ?? data.active_limit }} 项 · 每日
            {{ a.daily_limit ?? data.daily_limit }} 项</small
          >
          <div class="flex" v-if="!a.is_admin">
            <button class="soft" @click="edit(a)">额度</button>
            <button
              class="soft"
              :disabled="busy || !!a.disabled_at || !a.verified"
              :title="
                a.verified ? '仅发送到已验证的邮箱' : '用户尚未验证恢复邮箱'
              "
              @click="control(a, 'recovery')"
            >
              申请重置邮件
            </button>
            <button
              class="soft"
              :disabled="busy || !!a.disabled_at"
              @click="control(a, 'logout')"
            >
              撤销会话
            </button>
            <button
              :class="a.disabled_at ? 'soft' : 'danger'"
              :disabled="busy"
              @click="control(a, a.disabled_at ? 'enable' : 'disable')"
            >
              {{ a.disabled_at ? "启用" : "停用" }}
            </button>
          </div>
          <small v-else>仅服务器终端可管理</small>
        </div>
        <p v-if="!data.total">未找到匹配账户</p>
        <Pager
          :offset="offset"
          :size="limit"
          :total="data.total"
          @move="refresh"
        />
      </div>
      <div class="card" v-else-if="tab === '任务监控'">
        <h3>最近 20 项任务</h3>
        <p v-if="!data.recent.length">暂无任务</p>
        <div class="row item" v-for="r in data.recent" :key="r.id">
          <span>{{ r.username || "系统" }}</span><small>{{ r.id }}</small
          ><time>{{ date(r.started_at) }}</time
          ><span :class="['badge', r.status]">{{ labels[r.status] }}</span>
        </div>
      </div>
      <div class="card" v-else>
        <h3>最近 30 次管理操作</h3>
        <div class="row item" v-for="a in data.audit" :key="a.id">
          <span>{{ a.actor }}</span><b>{{ labels[a.action] }}</b
          ><span>{{ a.target === "registration" ? "注册设置" : a.target }}</span
          ><time>{{ date(a.occurred_at) }}</time>
        </div>
      </div>
      <Modal
        v-if="selected"
        :title="selected.username + ' · 任务额度'"
        @close="selected = undefined"
      >
        <form @submit.prevent="control(selected, 'quota')">
          <label
            >排队与运行总上限<input
              type="number"
              v-model.number="active"
              min="1"
              max="1000"
              :placeholder="String(data.active_limit)"
          /></label>
          <label
            >每日新任务上限<input
              type="number"
              v-model.number="daily"
              min="1"
              max="100000"
              :placeholder="String(data.daily_limit)"
          /></label>
          <p>清空字段恢复默认值。额度调整对后续提交生效。</p>
          <button :disabled="busy">保存额度</button>
        </form>
      </Modal>
    </template>
  </section>
</template>
<style scoped>
.admin {
  width: min(1120px, 94%);
  margin: 0 auto 60px;
  overflow-wrap: anywhere;
}
header {
  padding: 22px 0;
  border-bottom: 1px solid var(--line);
  margin-bottom: 24px;
}
nav {
  margin-bottom: 18px;
}
.flex,
.row {
  flex-wrap: wrap;
}
input {
  flex: 1;
  margin: 0;
}
.item {
  gap: 12px;
}
.item > div:first-child {
  min-width: 180px;
}
strong {
  margin-right: 8px;
}
.metrics .link {
  padding: 0;
}
@media (max-width: 680px) {
  nav button,
  .item button {
    padding: 7px 9px;
  }
  .metrics small {
    display: block;
    font-size: 11px;
  }
  .metrics b {
    font-size: 20px;
  }
  .metrics button {
    font-size: 12px;
  }
  .card {
    padding: 12px;
  }
  .flex {
    gap: 7px;
  }
}
</style>
