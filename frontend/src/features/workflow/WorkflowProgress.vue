<script setup lang="ts">
import { onMounted, onUnmounted, ref } from "vue";
import type { useWorkflowProgress } from "./workflowProgress";
import ProgressMeter from "../../shared/ProgressMeter.vue";
import WorkflowErrorMap from "./WorkflowErrorMap.vue";
import { computed } from "vue";
import { settings } from "../../api";
const sourceNames = computed(() => Object.fromEntries((settings.value?.sources || []).map(s => [s.id, s.name])));
const inflightStages: Record<string, string> = {
  waiting_store: "等待入库",
  storing: "正在入库",
};
const phases: Record<string, string> = {
  waiting_device: "等待本机设备回传",
  processing: "处理已返回结果",
  collect: "正在采集",
  resolve: "正在整理资讯",
  filter: "正在筛选",
  store: "正在写入和汇总",
};
const props = defineProps<{
  active: ReturnType<typeof useWorkflowProgress>["value"];
  compact?: boolean;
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
  <section v-for="(p, id) in props.active" :key="id" class="live-workflow" :class="{ card: !compact, compact, paused: p.status === 'paused' }">
    <div class="row">
      <strong>{{ compact ? '采集进度' : 'Workflow · ' + String(id).slice(0, 8) }}</strong>
      <small>{{
        p.status === "paused" ? "已暂停" : p.status === "queued" ? "等待执行" : phases[p.phase ?? "collect"]
      }}<template v-if="p.status !== 'paused'"> · 提交后 {{ elapsed(p.started_at) }}</template></small>
    </div>
    <ProgressMeter label="有效收录目标" :value="Math.max(p.kept ?? 0, p.stored)" :total="p.target" :active="p.status !== 'paused'" />
    <small v-if="p.target" class="remaining">距目标还差 {{ Math.max(0, p.target - Math.max(p.kept ?? 0, p.stored)) }} 条 · 已入库 {{ p.stored }} 条</small>
    <p v-if="(p.resolved ?? 0) > (p.filtered ?? 0) && !(p.kept ?? 0)" class="remaining">部分条目尚未完成筛选，请查看已筛选计数。</p>
    <div v-if="p.inflight_stages" class="remaining inflight-stages">
      <span v-for="(label, key) in inflightStages" :key="key">{{ label }} {{ p.inflight_stages[key] ?? 0 }}</span>
    </div>
    <div v-if="p.not_kept_reasons && Object.keys(p.not_kept_reasons).length" class="remaining">
      <span v-for="(count, reason) in p.not_kept_reasons" :key="reason" style="display: block">{{ reason }}：{{ count }} 条</span>
    </div>
    <div class="steps">
      <span
        >采集 <b>{{ p.collected ?? 0 }}</b></span
      >
      <span v-if="p.duplicate_urls">入队前识别重复链接 <b>{{ p.duplicate_urls }}</b></span>
      <span v-if="p.inflight_high"
        >管道在途 In-flight <b>{{ p.inflight ?? 0 }}</b> / 高水位 {{ p.inflight_high }} · 低水位
        {{ p.inflight_low }}</span
      >
      <span v-if="p.inflight_paused">采集已暂停 · 下游继续处理</span>
      <span
        >已筛选 <b>{{ p.filtered ?? 0 }}</b></span
      >
      <span
        >通过 <b>{{ p.kept ?? 0 }}</b></span
      >
      <span
        >已入库 <b>{{ p.stored }}</b></span
      >
      <span>筛选淘汰 <b>{{ p.filter_excluded_count ?? 0 }}</b> 条</span>
      <span>处理异常 <b>{{ p.processing_error_count ?? p.filter_failed ?? 0 }}</b></span>
      <span>整源失败 <b>{{ p.failed_source_count ?? p.failed_sources ?? 0 }}</b></span>
      <a v-if="p.error_count" :href="'#tasks/run/' + id">错误记录明细 {{ p.error_count }} 条（含来源失败）</a>
    </div>
    <WorkflowErrorMap v-if="p.error_count" :failures="p.error_preview || []" :stage-counts="p.error_stage_counts"
      :source-names="sourceNames" historical :detail-href="'#tasks/run/' + id" />
  </section>
</template>

<style scoped>
.live-workflow {
  margin-bottom: 1rem;
}
.compact { width: 100%; grid-column: 1 / -1; margin: .5rem 0 0; padding: .75rem 0 0; border-top: 1px solid var(--line); }
.remaining { display: block; margin-top: .55rem; color: var(--muted); }
.row strong::before { content: ''; display: inline-block; width: 7px; height: 7px; margin-right: .45rem; border-radius: 50%; background: var(--accent); animation: pulse 1.3s ease-in-out infinite; }
.paused .row strong::before { animation: none; background: var(--muted); }
@keyframes pulse { 50% { opacity: .3; } }
@media (prefers-reduced-motion: reduce) { .row strong::before { animation: none; } }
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
.inflight-stages { display: flex; flex-wrap: wrap; gap: .25rem .9rem; font-size: 12px; }
</style>
