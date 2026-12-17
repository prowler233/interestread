<script setup lang="ts">
import { computed, ref } from "vue";
import { Folder, Layers, FileText, ListTree, Plus } from "@lucide/vue";
const builder = ref<HTMLElement>();
function expand(open: boolean) {
  builder.value
    ?.querySelectorAll("details")
    .forEach((node) => (node.open = open));
}
import type { Workflow } from "../../api";
const draft = defineModel<Workflow>({ required: true });
const sections = computed(() => draft.value.topics.flatMap((t) => t.sections));
const section = () => ({ id: crypto.randomUUID(), title: "", keywords: [""] });
function add() {
  draft.value.topics.push({
    id: crypto.randomUUID(),
    title: "",
    sections: [section()],
  });
}
function move<T>(list: T[], i: number, d: number) {
  const [item] = list.splice(i, 1);
  list.splice(i + d, 0, item);
}
</script>
<template>
  <div class="builder" ref="builder">
    <section class="structure">
      <h3><ListTree /> Workflow 报告配置</h3>
      <small>主题 → 小标题 → 关键词</small>
      <div class="metadata">
        <label
          >Workflow 名称<input
            v-model.trim="draft.name"
            required
            maxlength="100"
        /></label>
      </div>
      <div class="tools">
        <strong>报告结构</strong>
        <button type="button" @click="expand(true)">展开全部</button>
        <button type="button" @click="expand(false)">收起全部</button>
        <button class="primary" type="button" @click="add">
          <Plus /> 新增主题
        </button>
      </div>
      <details v-for="(t, i) in draft.topics" :key="t.id" open>
        <summary>
          <Folder /> 主题 {{ i + 1 }}　{{ t.title || "未命名" }} ·
          {{ t.sections.length }} 个小标题
        </summary>
        <div class="line">
          <input
            required
            placeholder="主题名称"
            v-model.trim="t.title"
            maxlength="100"
          />
          <button
            type="button"
            :disabled="!i"
            @click="move(draft.topics, i, -1)"
          >
            ↑</button
          ><button
            type="button"
            :disabled="i === draft.topics.length - 1"
            @click="move(draft.topics, i, 1)"
          >
            ↓</button
          ><button type="button" @click="draft.topics.splice(i, 1)">
            删除
          </button>
        </div>
        <div class="part" v-for="(s, j) in t.sections" :key="s.id">
          <div class="line">
            <FileText /> {{ i + 1 }}.{{ j + 1
            }}<input
              v-model.trim="s.title"
              required
              placeholder="小标题"
              maxlength="100"
            />
            <button
              type="button"
              :disabled="!j"
              @click="move(t.sections, j, -1)"
            >
              ↑</button
            ><button
              type="button"
              :disabled="j === t.sections.length - 1"
              @click="move(t.sections, j, 1)"
            >
              ↓</button
            ><button
              type="button"
              :disabled="t.sections.length === 1"
              @click="t.sections.splice(j, 1)"
            >
              删除
            </button>
          </div>
          <div class="line term" v-for="(_, k) in s.keywords" :key="k">
            <input
              placeholder="关键词"
              required
              maxlength="100"
              v-model.trim="s.keywords[k]"
            />
            <button
              type="button"
              :disabled="!k"
              @click="move(s.keywords, k, -1)"
            >
              ↑</button
            ><button
              type="button"
              :disabled="k === s.keywords.length - 1"
              @click="move(s.keywords, k, 1)"
            >
              ↓</button
            ><button
              type="button"
              :disabled="s.keywords.length === 1"
              @click="s.keywords.splice(k, 1)"
            >
              移除
            </button>
          </div>
          <button type="button" @click="s.keywords.push('')">
            ＋ 添加关键词
          </button>
        </div>
        <button type="button" @click="t.sections.push(section())">
          ＋ 新增小标题
        </button>
      </details>
      <button class="append" type="button" @click="add">＋ 新增主题</button>
    </section>
    <div class="counts" role="complementary">
      <strong><Layers /> 配置预览</strong>
      <div class="stat">
        主题数量 <b>{{ draft.topics.length }}</b>
      </div>
      <div class="stat">
        小标题数量 <b>{{ sections.length }}</b>
      </div>
      <div class="stat">
        关键词总数
        <b>{{
          sections.reduce((n, s) => n + s.keywords.filter(Boolean).length, 0)
        }}</b>
      </div>
      <hr />
      <h4>{{ draft.name }}</h4>
      <small v-if="!draft.topics.length">添加主题后可预览报告目录。</small>
      <div v-for="(t, i) in draft.topics" :key="t.id" class="outline">
        <b>{{ i + 1 }}　{{ t.title || "未命名主题" }}</b>
        <div v-for="(s, j) in t.sections" :key="s.id">
          {{ i + 1 }}.{{ j + 1 }}　{{ s.title || "未命名小标题" }}
        </div>
      </div>
      <hr />
      <small
        >关键词搜索结果按查询归类；热榜和 Feed 的标题或摘要命中关键词即可收录。排除关键词优先。同一篇资讯可以归入多个小标题，不获取正文、不进行向量筛选。</small
      >
    </div>
  </div>
</template>
<style scoped>
.builder {
  display: grid;
  gap: 18px;
  min-width: 0;
  grid-template-columns: minmax(0, 1fr) 220px;
  align-items: start;
  margin: 18px 0;
  container-type: inline-size;
}
.structure {
  min-width: 0;
}
.metadata,
.tools,
.stat {
  display: flex;
  gap: 10px;
  align-items: center;
  justify-content: space-between;
}
.metadata {
  background: #f5f8ff;
  border-radius: 12px;
  padding: 12px;
  margin: 14px 0;
  align-items: flex-end;
}
.metadata label {
  margin: 0;
  flex: 1;
}
.metadata label + label {
  max-width: 110px;
}
.metadata input,
.line input {
  margin: 0;
  min-height: 36px;
  padding: 7px 9px;
}
.tools {
  flex-wrap: wrap;
  gap: 5px;
}
.tools strong {
  margin-right: auto;
}
.builder .tools .primary {
  color: white;
  background: #175ae2;
}
.builder .append {
  border: 1px dashed #b7c9eb;
  width: 100%;
  margin: 8px 0;
  background: white;
  padding: 10px;
}
.builder .counts {
  background: #fafcff;
  padding: 16px;
  border: 1px solid #dee6f4;
  border-radius: 12px;
  position: sticky;
  top: 8px;
  word-break: break-word;
  font-size: 14px;
}
.stat,
.outline {
  margin: 10px 0;
  color: #415275;
}
.outline div {
  padding-left: 8px;
  font-size: 13px;
}
.counts hr {
  border: none;
  border-top: 1px solid #dae2f3;
  margin: 18px 0;
}
.term input {
  border-radius: 20px;
  background: #eff5ff;
}
.builder svg {
  color: #2767cf;
}
.primary svg {
  color: white;
}
@container (max-width:740px) {
  .structure,
  .builder .counts {
    grid-column: 1/-1;
  }
  .builder .counts {
    position: static;
  }
}
@container (max-width:440px) {
  .builder .part,
  .builder details {
    padding: 6px;
  }
  .line svg {
    display: none;
  }
  .builder .line button {
    padding: 4px;
  }
  .metadata {
    padding: 6px;
  }
}

.builder details,
.part {
  border: 1px solid #dce4f4;
  padding: 12px;
  border-radius: 10px;
  background: white;
  margin: 8px 0;
}
.builder summary {
  background: #ebf2ff;
  padding: 10px;
  color: #194699;
  border-radius: 8px;
  cursor: pointer;
}
.line {
  display: flex;
  gap: 5px;
  align-items: center;
  margin: 8px 0;
}
.line input {
  min-width: 0;
  flex: 1;
  width: 0;
}
.builder button {
  background: #eff4ff;
  color: #1854be;
  border: 0;
  min-height: 30px;
  padding: 5px 9px;
  font-size: 13px;
}
.builder button:disabled {
  opacity: 0.35;
}
</style>
