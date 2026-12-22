<script setup lang="ts">
import type { PublicError } from "../api";
defineProps<{ error?: PublicError | null; traceId?: string }>();
</script>
<template>
  <div class="error-card" role="alert">
    <strong>{{ error?.title || "此步骤未完成" }}</strong>
    <p>{{ error?.message || "旧记录尚未保存具体错误分类，请展开技术详情查看原因。" }}</p>
    <p class="suggestion">建议：{{ error?.suggestion || "请检查对应阶段和来源，必要时重试。" }}</p>
    <details v-if="error?.code || traceId"><summary>排查标识</summary>
      <small v-if="error?.code">错误类型：{{ error.code }}</small>
      <small v-if="traceId">Trace ID：{{ traceId }}</small>
    </details>
  </div>
</template>
<style scoped>
.error-card { padding: 12px 14px; border-left: 3px solid #c76c49; background: #fff5ef; border-radius: 6px; margin: 8px 0; }
p { margin: 6px 0; white-space: pre-wrap; }
.suggestion { color: var(--muted); }
summary { cursor: pointer; }
small { display: block; overflow-wrap: anywhere; margin-top: 5px; }
</style>
