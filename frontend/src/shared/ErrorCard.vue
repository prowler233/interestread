<script setup lang="ts">
import type { PublicError } from "../api";
defineProps<{ error?: PublicError | null; traceId?: string }>();
</script>
<template>
  <div class="error-card" role="alert">
    <strong>本次操作未完成</strong>
    <p v-if="error?.category === 'authentication'">请重新登录后再试。</p>
    <p v-else-if="error?.category === 'validation'">请检查填写的内容后重新提交。</p>
    <p v-else>你可以稍后重试，或更换来源后再试。</p>
  </div>
</template>
<style scoped>
.error-card { padding: 12px 14px; border-left: 3px solid #c76c49; background: #fff5ef; border-radius: 6px; margin: 8px 0; }
p { margin: 6px 0; white-space: pre-wrap; }
.suggestion { color: var(--muted); }
summary { cursor: pointer; }
small { display: block; overflow-wrap: anywhere; margin-top: 5px; }
</style>
