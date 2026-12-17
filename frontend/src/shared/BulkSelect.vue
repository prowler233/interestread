<script setup lang="ts">
import { computed } from "vue";

const props = defineProps<{
  scope: string;
  items: string[];
  selected: string[];
  busy: boolean;
  grant?: boolean;
  filtered?: boolean;
}>();
const emit = defineEmits<{ change: [values: string[]] }>();
const visible = computed(() => new Set(props.items));
const count = computed(
  () => props.selected.filter((v) => visible.value.has(v)).length,
);
const all = computed(() => count.value === visible.value.size);
const label = computed(() => {
  if (props.grant && props.filtered)
    return all.value ? "撤销筛选结果授权" : "授权全部筛选结果";
  if (props.grant) return all.value ? "取消全部授权" : "全选授权";
  return all.value ? "取消全选" : "全选";
});
function toggle() {
  const next = all.value
    ? props.selected.filter((v) => !visible.value.has(v))
    : [...new Set([...props.selected, ...props.items])];
  emit("change", next);
}
</script>

<template>
  <button
    v-if="items.length"
    class="soft bulk-select"
    type="button"
    :disabled="busy"
    :aria-label="scope + ' · ' + label"
    @click="toggle"
  >
    {{ label }}（{{ items.length }}）
  </button>
</template>
