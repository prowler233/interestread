<script setup lang="ts">
import { ref, watch } from 'vue';
import { api } from '../api';
import type { PublicError } from '../api';
import ErrorCard from './ErrorCard.vue';
const props = defineProps<{ traceId: string }>();
type Entry = { id: string; stage: string; error?: PublicError; error_type?: string; reason: string; stack: string; code_file?: string; code_line?: number; code_function?: string; duration_ms: number; parent_span_id?: string };
const data = ref<{ available: boolean; items: Entry[]; spans: Entry[]; total: number } | null>(null);
const busy = ref(false);
const failed = ref(false);
watch(() => props.traceId, () => { data.value = null; failed.value = false; });
async function load() {
  busy.value = true; failed.value = false;
  try { data.value = await api('/traces/' + props.traceId + '?limit=100'); }
  catch { failed.value = true; }
  finally { busy.value = false; }
}
</script>
<template>
  <section class="trace-details">
    <button :disabled="busy" @click="load">{{ busy ? '查询中…' : '查询异常与调用链' }}</button>
    <details><summary>排查编号（供定位问题）</summary><code>{{ traceId }}</code></details>
    <p v-if="failed || data?.available === false">Trace 暂不可用，请稍后重试。</p>
    <template v-else-if="data">
      <p>异常 {{ data.total }} 条（最多显示 100 条）</p>
      <article v-for="item in data.items" :key="item.id">
        <ErrorCard :error="item.error" />
        <details><summary>技术详情 · {{ item.stage }}</summary>
        <p>{{ item.error_type }} · {{ item.reason }}</p>
        <p>{{ item.code_file }}:{{ item.code_line }} {{ item.code_function }}</p>
        <pre>{{ item.stack }}</pre>
        </details>
      </article>
      <details><summary>调用链与阶段耗时</summary>
        <div v-for="item in data.spans" :key="item.id">
          <code>{{ item.id }}</code> ← <code>{{ item.parent_span_id || '根节点' }}</code>
          {{ item.stage }} · {{ item.duration_ms.toFixed(2) }} ms
        </div>
      </details>
    </template>
  </section>
</template>
<style scoped>
.trace-details { display: grid; gap: .7rem; margin-block: 1rem; }
code, pre { overflow-wrap: anywhere; white-space: pre-wrap; }
pre { max-height: 30rem; overflow: auto; }
summary { cursor: pointer; overflow-wrap: anywhere; }
</style>
