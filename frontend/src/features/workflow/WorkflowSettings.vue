<script setup lang="ts">
import { defineAsyncComponent, ref } from "vue";
import { api, loadSettings, notify, settings, workflow } from "../../api";
import WorkflowEditor from "./WorkflowEditor.vue";

defineProps<{ section: "rules" | "sources" }>();
const Sources = defineAsyncComponent(() => import("../sources/Sources.vue"));
const draft = ref(workflow(settings.value?.effective.keyword));
const include = ref(draft.value.include.join("\n"));
const exclude = ref(draft.value.exclude.join("\n"));
const saving = ref(false);
const excludeWords = (value: string) => [...new Set(
  value.split(/[\r\n,，;；]+/).map(word => word.trim()).filter(Boolean),
)];

async function save() {
  if (saving.value) return;
  saving.value = true;
  try {
    await api("/me/preferences", "PUT", {
      ...settings.value!.effective,
      keyword: {
        ...draft.value,
        include: draft.value.topics.length ? [] : include.value.split(/\r?\n/).map(word => word.trim()).filter(Boolean),
        exclude: excludeWords(exclude.value),
      },
    });
    await loadSettings();
    notify("Workflow 规则已保存");
  } finally {
    saving.value = false;
  }
}
</script>

<template>
  <div class="row heading workflow-heading">
    <div><h2>Workflow 采集设置</h2><p>管理自动采集的主题、关键词和来源，仅用于 Workflow。</p></div>
  </div>
  <nav class="settings-tabs" aria-label="Workflow 设置">
    <a href="#workflow/rules" :aria-current="section === 'rules' ? 'page' : undefined">主题与关键词</a>
    <a href="#workflow/sources" :aria-current="section === 'sources' ? 'page' : undefined">采集来源 <small>{{ settings?.effective.source_ids.length }}</small></a>
  </nav>
  <Sources v-if="section === 'sources'" />
  <form v-else class="card workflow-rules" @submit.prevent="save">
    <WorkflowEditor v-model="draft" />
    <label v-if="!draft.topics.length && settings?.effective.keyword.include.length">
      包含关键词<textarea v-model="include" rows="3" placeholder="每行一条" />
    </label>
    <label>排除关键词<textarea id="excludeKeywords" v-model="exclude" rows="3" placeholder="用换行、逗号或分号分隔" /></label>
    <p>排除词优先于主题关键词。保存后，新建 Workflow 使用这些规则，已有任务按原规则继续。</p>
    <button :disabled="saving">{{ saving ? "保存中…" : "保存 Workflow 规则" }}</button>
  </form>
</template>

<style scoped>
.workflow-heading { justify-content: space-between; align-items: flex-start; gap: 12px; flex-wrap: wrap; }
.workflow-heading p { margin: 4px 0 0; }
.settings-tabs { display: flex; flex-direction: row; flex-wrap: wrap; gap: 6px; padding: 0; border-bottom: 1px solid var(--line); margin: 0 0 20px; }
.settings-tabs a { display: inline-flex; align-items: center; padding: 10px 16px; color: var(--muted); border-radius: 0; border-bottom: 2px solid transparent; }
.settings-tabs a[aria-current] { color: var(--accent); background: transparent; border-color: var(--accent); font-weight: 600; }
.settings-tabs small { display: inline; margin: 0 0 0 6px; }
.workflow-rules > label { margin-top: 18px; }
</style>
