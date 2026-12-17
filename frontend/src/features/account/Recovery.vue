<script setup lang="ts">
import { ref } from "vue";
import { api, security, loadSecurity, notify } from "../../api";
const props = defineProps<{ binding?: boolean }>();
const emit = defineEmits(["back"]);
const username = ref(""),
  email = ref(""),
  password = ref(""),
  repeat = ref(""),
  code = ref("");
const sent = ref(false),
  busy = ref(false);
function onlyDigits(event: Event) {
  code.value = (event.target as HTMLInputElement).value
    .replace(/\D/g, "")
    .slice(0, 5);
}
async function send() {
  if (busy.value) return;
  if (sent.value && !/^\d{5}$/.test(code.value)) {
    notify("请输入 5 位数字验证码", true);
    return;
  }
  busy.value = true;
  try {
    if (!sent.value) {
      if (props.binding)
        await api("/me/recovery-email", "POST", {
          email: email.value.trim(),
          current_password: password.value,
        });
      else
        await api("/auth/forgot-password", "POST", {
          username: username.value.trim(),
        });
      sent.value = true;
      return;
    }
    if (props.binding) {
      await api("/me/recovery-email/verify", "POST", {
        code: code.value.trim(),
      });
      sent.value = false;
      await loadSecurity();
      notify("恢复邮箱已验证");
    } else {
      if (password.value !== repeat.value)
        throw Error("两次输入的新密码不一致");
      await api("/auth/reset-password", "POST", {
        username: username.value.trim(),
        code: code.value.trim(),
        new_password: password.value,
      });
      notify("密码已重置，请重新登录");
      emit("back");
    }
  } finally {
    password.value = repeat.value = code.value = "";
    busy.value = false;
  }
}
</script>
<template>
  <form
    :id="binding ? 'binding' : 'login'"
    :class="{ card: binding }"
    @submit.prevent="send"
    method="post"
  >
    <template v-if="binding">
      <h3>恢复邮箱</h3>
      <p>
        {{
          security?.recovery_email
            ? "已验证 · " + security.recovery_email
            : "尚未绑定。忘记密码时需要已验证的邮箱，通知邮箱不会自动用于找回。"
        }}
      </p>
      <template v-if="!sent">
        <label
          >邮箱地址<input
            v-model.trim="email"
            type="email"
            autocomplete="email"
            required
            maxlength="254"
        /></label>
        <label
          >当前密码<input
            v-model="password"
            type="password"
            minlength="8"
            maxlength="256"
            autocomplete="current-password"
            required
        /></label>
      </template>
    </template>
    <template v-else>
      <h2>找回密码</h2>
      <p>请输入用户名。尚未绑定恢复邮箱时，请联系服务器管理者核实身份。</p>
      <label
        >用户名<input
          v-model.trim="username"
          :readonly="sent"
          autocomplete="username"
          minlength="2"
          maxlength="64"
          required
      /></label>
    </template>
    <template v-if="sent">
      <p>
        {{
          binding
            ? "验证码已发送至 " + email
            : "若账户已绑定恢复邮箱，将收到一封验证码邮件。"
        }}
        验证码 10 分钟内有效。
      </p>
      <label
        >邮件验证码<input
          v-model="code"
          @input="onlyDigits"
          required
          inputmode="numeric"
          pattern="[0-9]{5}"
          minlength="5"
          maxlength="5"
          autocomplete="one-time-code"
          placeholder="5 位数字验证码"
      /><small>请输入 5 位数字验证码，10 分钟内有效。</small></label>
      <template v-if="!binding">
        <label
          >新密码<input
            type="password"
            minlength="8"
            maxlength="256"
            v-model="password"
            autocomplete="new-password"
            required
        /></label>
        <label
          >确认密码<input
            type="password"
            minlength="8"
            maxlength="256"
            v-model="repeat"
            autocomplete="new-password"
            required
        /></label>
      </template>
    </template>
    <button :disabled="busy">
      {{
        busy
          ? "处理中…"
          : sent
            ? binding
              ? "确认绑定"
              : "重置密码"
            : "发送验证码"
      }}
    </button>
    <button
      type="button"
      v-if="sent"
      class="link"
      @click="
        sent = false;
        code = password = repeat = '';
      "
    >
      重新填写
    </button>
    <button type="button" v-if="!binding" class="link" @click="emit('back')">
      返回登录
    </button>
  </form>
</template>
