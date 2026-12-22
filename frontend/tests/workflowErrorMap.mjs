import assert from "node:assert/strict";
import { createServer } from "vite";
import { createSSRApp } from "vue";
import { renderToString } from "@vue/server-renderer";

const server = await createServer({ server: { middlewareMode: true }, logLevel: "error" });
try {
  const { workflowErrorCounts, workflowStep } = await server.ssrLoadModule("/src/features/workflow/workflowErrorMap.ts");
  const { default: Component } = await server.ssrLoadModule("/src/features/workflow/WorkflowErrorMap.vue");
  const sourceError = { code: "SOURCE_GONE", category: "source", title: "来源地址已失效", message: "来源返回 404，当前地址不存在。", suggestion: "请更新订阅地址。", retryable: false };
  const failures = [
    { stage: "fetch", source_id: "test-feed", error_count: 2, error: sourceError },
    { stage: "store", source_id: "other", error: { ...sourceError, title: "数据库暂不可用" } },
    { stage: "unexpected-stage", error: sourceError },
  ];
  const counts = workflowErrorCounts(failures);
  assert.equal(counts.fetch, 2);
  assert.equal(counts.store, 1);
  assert.equal(counts.run, 1);
  assert.equal(workflowStep("enrich"), "content");
  assert.equal(workflowErrorCounts(failures, { fetch: 30, enrich: 8 }).fetch, 30);
  const html = await renderToString(createSSRApp(Component, { failures, sourceNames: { "test-feed": "测试订阅源" } }));
  assert.ok(html.includes("来源采集：异常 2 条"));
  assert.ok(html.includes("出错位置：来源采集 → 测试订阅源"));
  assert.ok(html.includes("来源地址已失效"));
  assert.ok(html.includes("请更新订阅地址"));
  assert.ok(!html.includes("数据库暂不可用")); // 默认展开首个出错节点。
  const malicious = await renderToString(createSSRApp(Component, { failures: [{ stage: "fetch", source_id: "<script>alert(1)</script>", error: sourceError }] }));
  assert.ok(!malicious.includes("<script>"));
  const empty = await renderToString(createSSRApp(Component, { failures: [] }));
  assert.ok(empty.includes("尚未报告错误"));
  assert.ok(!empty.includes("已完成")); // 没有错误记录不代表所有阶段执行成功。
  console.log("Workflow error map: counts, locations, initial selection, escaping and empty state passed");
} finally {
  await server.close();
}
