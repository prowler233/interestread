<script setup lang="ts">
import { ref, onMounted, onBeforeUnmount } from "vue";
import { X } from "@lucide/vue";
import { notice } from "../api";
defineProps<{ title: string }>();
defineEmits(["close"]);
const dialog = ref<HTMLDialogElement>();
onMounted(() => {
  notice.value.text = "";
  dialog.value?.showModal();
});
onBeforeUnmount(() => dialog.value?.close());
</script>
<template>
  <dialog ref="dialog" @cancel.prevent="$emit('close')" :aria-label="title">
    <div class="row">
      <h3>{{ title }}</h3>
      <button class="icon" aria-label="关闭窗口" @click="$emit('close')">
        <X />
      </button>
    </div>
    <div class="alert" v-if="notice.error && notice.text" role="alert">
      {{ notice.text }}
    </div>
    <slot />
  </dialog>
</template>
