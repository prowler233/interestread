<script setup lang="ts">
import { ref, onMounted } from "vue";
import {
  Layers,
  ArrowRight,
  Eye,
  EyeOff,
  LockKeyhole,
  UserRound,
} from "@lucide/vue";
import { api, login, adminPage, notify } from "./api";
import Recovery from "./Recovery.vue";
const forgot = ref(false),
  localAdmin = ref(false);
const opened = ref(false),
  register = ref(false),
  busy = ref(false),
  show = ref(false);
const username = ref(""),
  password = ref("");
onMounted(async () => {
  const options = await api<{
    registration_enabled: boolean;
    local_admin_test?: boolean;
  }>("/auth/options");
  opened.value = options.registration_enabled;
  localAdmin.value = !!options.local_admin_test;
});
async function enter() {
  if (busy.value) return;
  busy.value = true;
  try {
    const body = { username: username.value.trim(), password: password.value };
    if (register.value) {
      await api("/auth/register", "POST", body);
      register.value = false;
      location.hash = "security";
      notify("注册成功，请验证恢复邮箱以便以后找回密码");
    }
    await login(body);
  } finally {
    busy.value = false;
  }
}
</script>

<template>
  <section id="welcome">
    <div class="cover">
      <div class="brand"><Layers />InterestRead</div>
      <div>
        <small>INTERESTREAD &nbsp; / &nbsp; RESEARCH SPACE</small>
        <h1>追踪事件，<br />读懂变化。</h1>
        <p>把分散的资讯连成时间线，让每条结论都有出处。</p>
      </div>
      <svg class="orbits" viewBox="0 0 640 430" aria-hidden="true">
        <defs>
          <radialGradient id="light">
            <stop stop-color="#9a91ff" stop-opacity=".48" />
            <stop offset="1" stop-color="#5954ce" stop-opacity="0" />
          </radialGradient>
        </defs>
        <circle cx="360" cy="255" r="280" fill="url(#light)" />
        <g fill="none" stroke="#babaff" transform="rotate(-23 340 260)">
          <ellipse
            v-for="i in 15"
            :key="i"
            cx="340"
            :cy="240 + i * 4"
            :rx="30 + i * 27"
            :ry="14 + i * 11"
            :opacity="1 - i * 0.054"
          />
          <path
            d="M-50 263H800M340 35V510"
            stroke-dasharray="3 8"
            opacity=".6"
          />
          <g fill="#c6c5ff">
            <circle cx="147" cy="195" r="6" />
            <circle cx="496" cy="320" r="5" />
            <circle cx="248" cy="343" r="4" />
          </g>
          <circle cx="340" cy="263" r="23" fill="#ffb686" opacity=".25" />
          <circle cx="340" cy="263" r="9" fill="#ffc69f" stroke="none" />
        </g>
      </svg>
    </div>
    <Recovery v-if="forgot" @back="forgot = false" />
    <form v-else id="login" @submit.prevent="enter" method="post">
      <h2>
        {{ adminPage ? "管理员登录" : register ? "创建账户" : "欢迎回来" }}
      </h2>
      <p>
        {{
          adminPage
            ? "使用已授权的管理账户登录。"
            : register
              ? "注册后请验证你的密码恢复邮箱。"
              : "登录 InterestRead，继续你的调查。"
        }}
      </p>
      <label
        >用户名
        <div class="input">
          <UserRound /><input
            id="username"
            v-model="username"
            autocomplete="username"
            required
            pattern="[a-zA-Z0-9][a-zA-Z0-9_.\-]{2,63}"
            placeholder="字母或数字开头，至少 3 位"
          /></div
      ></label>
      <label
        >密码
        <div class="input">
          <LockKeyhole /><input
            id="password"
            v-model="password"
            :type="show ? 'text' : 'password'"
            required
            minlength="12"
            maxlength="256"
            :autocomplete="register ? 'new-password' : 'current-password'"
            placeholder="至少 12 个字符"
          /><button
            type="button"
            class="icon"
            aria-label="切换密码可见性"
            @click="show = !show"
          >
            <EyeOff v-if="show" /><Eye v-else />
          </button></div
      ></label>
      <button id="enter" :disabled="busy">
        {{ busy ? "处理中…" : register ? "注册并登录" : "登录" }} <ArrowRight />
      </button>
      <button
        v-if="opened && !adminPage"
        id="toggle"
        type="button"
        class="link"
        @click="register = !register"
      >
        {{ register ? "已有账户？返回登录" : "还没有账户？立即注册" }}
      </button>
      <p v-else-if="!adminPage">暂未开放注册，请联系管理员创建账户。</p>
      <div class="row">
        <button
          v-if="!register"
          type="button"
          class="link"
          id="forgot"
          @click="forgot = true"
        >
          忘记密码？
        </button>
        <a
          v-if="adminPage || localAdmin"
          :href="adminPage ? '/' : '/admin/login'"
          >{{ adminPage ? "用户登录" : "管理员登录" }}</a
        >
      </div>
    </form>
  </section>
</template>
