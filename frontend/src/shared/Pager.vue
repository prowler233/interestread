<script setup lang="ts">
import { ChevronLeft, ChevronRight } from "@lucide/vue";
defineProps<{ total: number; offset: number; size: number }>();
defineEmits<{ move: [offset: number] }>();
</script>
<template>
  <div class="row pager" v-if="total > size">
    <span
      >{{ offset + 1 }} – {{ Math.min(total, offset + size) }} /
      {{ total }}</span
    >
    <div class="flex">
      <button
        class="soft"
        aria-label="上一页"
        :disabled="offset === 0"
        @click="$emit('move', offset - size)"
      >
        <ChevronLeft />
      </button>
      <button
        class="soft"
        aria-label="下一页"
        :disabled="offset + size >= total"
        @click="$emit('move', offset + size)"
      >
        <ChevronRight />
      </button>
    </div>
  </div>
</template>
