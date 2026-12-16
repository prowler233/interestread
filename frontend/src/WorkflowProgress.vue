<script setup lang="ts">
import { onMounted, onUnmounted, ref } from "vue";
import type { useWorkflowProgress } from "./workflowProgress";
const phases: Record<string, string> = {
  waiting_device: "等待本机设备回传",
  processing: "处理已返回结果",
  collect: "正在采集",
  resolve: "正在补全正文",
  filter: "正在筛选",
  store: "正在写入和汇总",
};
const props = defineProps<{
  active: ReturnType<typeof useWorkflowProgress>["value"];
}>();
const now = ref(Date.now());
let timer: number;
onMounted(() => {
  timer = window.setInterval(() => (now.value = Date.now()), 1000);
});
onUnmounted(() => clearInterval(timer));
function elapsed(started: string | null | undefined) {
  if (!started) return "—";
  const seconds = Math.max(0, Math.floor((now.value - Date.parse(started)) / 1000));
  if (seconds < 60) return seconds + " 秒";
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return minutes + " 分 " + (seconds % 60) + " 秒";
  return (
    Math.floor(minutes / 60) + " 时 " + (minutes % 60) + " 分"
  );
}
</script>

<template>
  <section v-for="(p, id) in props.active" :key="id" class="card live-workflow">
    <div class="row">
      <strong>Workflow · {{ String(id).slice(0, 8) }}</strong>
      <small>{{
        p.status === "queued" ? "等待执行" : phases[p.phase ?? "collect"]
      }} · 已用时 {{ elapsed(p.started_at) }}</small>
    </div>
    <div
      v-if="p.sources_total && (p.sources_done ?? 0) < p.sources_total"
      class="row source-progress"
    >
      <progress
        :max="p.sources_total"
        :value="p.sources_done ?? 0"
        aria-label="已处理来源"
      ></progress>
      <small>已处理 {{ p.sources_done }} / {{ p.sources_total }} 个来源</small>
    </div>
    <div class="steps">
      <span
        >采集 <b>{{ p.collected ?? 0 }}</b></span
      >
      <span
        >正文处理 <b>{{ p.resolved ?? 0 }}</b>（缺失
        {{ p.missing ?? 0 }}）</span
      >
      <span
        >已筛选 <b>{{ p.filtered ?? 0 }}</b></span
      >
      <span
        >通过 <b>{{ p.kept ?? 0 }}</b></span
      >
      <span
        >已入库 <b>{{ p.stored }}</b></span
      >
      <span
        >失败 <b>{{ p.failed ?? 0 }}</b></span
      >
    </div>
  </section>
</template>

<style scoped>
.live-workflow {
  margin-bottom: 1rem;
}
.steps {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem 1.5rem;
  margin-top: 0.65rem;
}
.steps b {
  font-variant-numeric: tabular-nums;
  color: var(--accent);
}
.source-progress {
  margin-top: 0.5rem;
}
.source-progress progress {
  flex: 1;
  min-width: 5rem;
  height: 0.55rem;
  accent-color: var(--accent);
}
</style>
