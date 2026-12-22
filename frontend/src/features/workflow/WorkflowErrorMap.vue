<script setup lang="ts">
import { computed, ref } from "vue";
import ErrorCard from "../../shared/ErrorCard.vue";
import { workflowSteps, workflowStep, workflowErrorCounts, type WorkflowFailure } from "./workflowErrorMap";

const props = defineProps<{
  failures: WorkflowFailure[];
  stageCounts?: Record<string, number>;
  sourceNames?: Record<string, string>;
  historical?: boolean;
  detailHref?: string;
}>();
const selected = ref<string>();
const counts = computed(() => workflowErrorCounts(props.failures, props.stageCounts));
const total = computed(() => Object.values(counts.value).reduce((sum, n) => sum + n, 0));
const chosen = computed(() => selected.value || workflowSteps.find(step => counts.value[step.id])?.id);
const chosenLabel = computed(() => workflowSteps.find(step => step.id === chosen.value)?.label);
const visible = computed(() => props.failures.filter(f => workflowStep(f.stage) === chosen.value));
</script>

<template>
  <section class="workflow-error-map" aria-label="Workflow 错误定位">
    <div class="map-heading"><strong>流程错误定位</strong><span>{{ total ? `${total} 条错误记录` : "尚未报告错误" }}</span></div>
    <p class="map-hint">{{ historical ? "包含恢复前的历史记录。" : "显示本轮结果中的异常。" }}点击标有“异常”的节点，查看出错来源和处理建议。</p>
    <div class="error-nodes" role="group" aria-label="按出错阶段筛选">
      <button v-for="(step, index) in workflowSteps" :key="step.id" type="button"
        :class="{ failed: counts[step.id], chosen: chosen === step.id }"
        :aria-pressed="chosen === step.id" :aria-label="`${step.label}：${counts[step.id] ? '异常 ' + counts[step.id] + ' 条' : '未报告错误'}`"
        @click="selected = step.id">
        <span class="node-number" aria-hidden="true">{{ counts[step.id] ? '!' : index + 1 }}</span>
        <b>{{ step.label }}</b><small>{{ counts[step.id] ? `异常 ${counts[step.id]} 条` : "未报告错误" }}</small>
      </button>
    </div>
    <div v-if="chosen" class="node-detail" aria-live="polite" aria-atomic="true">
      <h4>{{ chosenLabel }}<span v-if="counts[chosen]"> · 异常位置</span></h4>
      <p v-if="!counts[chosen]">该阶段尚未报告错误。</p>
      <p v-else-if="!visible.length">该阶段的记录不在当前预览中，请查看完整错误记录。</p>
      <article v-for="(failure, index) in visible" :key="failure.id || `${failure.stage}-${index}`" class="failure-location">
        <strong>出错位置：{{ chosenLabel }} → {{ failure.source_id ? (sourceNames?.[failure.source_id] || failure.source_id) : '任务整体' }}</strong>
        <small v-if="failure.attempts">已尝试 {{ failure.attempts }} 次</small>
        <ErrorCard :error="failure.error" :trace-id="failure.trace_id || undefined" />
      </article>
      <a v-if="detailHref" :href="detailHref">打开任务，查看完整错误记录 →</a>
    </div>
  </section>
</template>

<style scoped>
.workflow-error-map { margin: 1rem 0; padding: 1rem; border: 1px solid var(--line, #ddd); border-radius: 10px; background: var(--card, #fff); }
.map-heading { display: flex; flex-wrap: wrap; gap: .4rem 1rem; align-items: center; }
.map-heading > span, .map-hint { color: var(--muted, #666); font-size: 12px; }
.map-hint { margin: .5rem 0 .8rem; }
.error-nodes { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: .6rem; }
.error-nodes button { display: grid; gap: .3rem; justify-items: start; min-width: 0; margin: 0; padding: .7rem; background: #f5f6f7; border: 1px solid #d8dde2; color: #38424c; border-radius: 8px; text-align: left; }
.error-nodes button.failed { background: #fff2ed; border-color: #c95132; color: #94371f; }
.error-nodes button.chosen { outline: 2px solid currentColor; outline-offset: 2px; }
.error-nodes button:focus-visible { outline: 3px solid #276bba; outline-offset: 3px; }
.node-number { display: grid; place-items: center; width: 22px; height: 22px; border: 1px solid currentColor; border-radius: 50%; font-weight: 700; }
.error-nodes small { font-size: 11px; }
.node-detail { margin-top: 1rem; padding-top: .8rem; border-top: 1px solid var(--line, #ddd); }
h4 { margin: 0 0 .7rem; font-size: 14px; }
.failure-location { margin-top: .8rem; overflow-wrap: anywhere; }
.failure-location > small { display: block; color: var(--muted, #666); margin-top: .3rem; }
.node-detail > a { display: inline-block; margin-top: .5rem; }
@media (max-width: 540px) { .error-nodes { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
</style>
