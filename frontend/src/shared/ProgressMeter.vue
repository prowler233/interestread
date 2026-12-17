<script setup lang="ts">
import { computed } from "vue";
const props = defineProps<{ label: string; value?: number; total?: number | null; active?: boolean }>();
const known = computed(() => Number.isFinite(props.total) && (props.total ?? 0) > 0);
const percent = computed(() => Math.min(100, Math.max(0, Math.floor((props.value ?? 0) / (props.total || 1) * 100))));
</script>

<template>
  <div class="meter">
    <div class="meter-label">
      <span>{{ label }}</span>
      <b v-if="known">{{ value ?? 0 }} / {{ total }} <small>· {{ percent }}%</small></b>
      <small v-else>处理中…</small>
    </div>
    <div class="meter-track" :class="{ pending: !known, active }" role="progressbar"
      :aria-label="label" :aria-valuemin="0" :aria-valuemax="known ? total! : undefined"
      :aria-valuenow="known ? Math.min(value ?? 0, total!) : undefined" :aria-busy="active">
      <div v-if="known" class="meter-fill" :style="{ width: percent + '%' }"></div>
      <div v-else class="meter-pending"></div>
    </div>
  </div>
</template>

<style scoped>
.meter { margin-top: .8rem; }
.meter-label { display: flex; justify-content: space-between; align-items: baseline; gap: .75rem; margin-bottom: .4rem; font-size: .85rem; }
.meter-label b { font-variant-numeric: tabular-nums; white-space: nowrap; }
.meter-label small { color: var(--muted); font-weight: normal; }
.meter-track { height: 11px; overflow: hidden; border-radius: 999px; background: #e9e8f4; }
.meter-fill { height: 100%; border-radius: inherit; background: linear-gradient(90deg, var(--accent), #8b83ef); transition: width .35s ease; }
.active .meter-fill { background-size: 24px 24px; background-image: linear-gradient(45deg, #ffffff22 25%, transparent 25%, transparent 50%, #ffffff22 50%, #ffffff22 75%, transparent 75%); background-color: var(--accent); animation: flowing 1s linear infinite; }
.meter-pending { width: 35%; height: 100%; border-radius: inherit; background: var(--accent); animation: waiting 1.4s ease-in-out infinite; }
@keyframes flowing { to { background-position: 24px 0; } }
@keyframes waiting { from { transform: translateX(-110%); } to { transform: translateX(390%); } }
@media (prefers-reduced-motion: reduce) { .meter-fill, .meter-pending { animation: none !important; transition: none; } }
</style>
