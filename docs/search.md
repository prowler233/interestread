# 搜索服务配置

支持 Tavily、Exa、Brave Search、Serper 和博查的原生搜索 API，同时保留原有 DeepSeek 搜索适配。搜索 Key 与分析模型 Key 分开保存。

搜索协议在 `src/news/search_adapters.py` 独立适配：每个适配器负责构建服务商请求、校验响应并归一化标题、链接、摘要、正文和发布时间。业务流程使用统一模型，鉴权、限额、缓存、证据与引用校验继续共用。新增服务商应注册完整的协议适配器，不只是添加显示名称。

个人配置：在「API 密钥」选择用途「搜索」，选择服务商并保存对应 Key，可以保存多个服务商。随后在「通用设置」的「默认搜索服务」中选择服务并保存，再新建任务。无需填写模型名称或接口地址。

选择自动时，优先使用已配置 Key 的服务端默认服务，再按开放列表顺序选择有 Key 的服务。明确选择服务后，需要先保存对应 Key；请求失败不会自动切换到另一家收费服务。

在 `config/llm.yaml` 中保留原有顶层 `providers` 分析模型目录，搜索配置示例：

```yaml
search:
  provider: tavily
  enabled: true
  providers: [tavily, exa, brave, serper, bocha]
```

`enabled` 是搜索总开关，`provider` 是服务端默认值，`providers` 是允许使用的服务列表，也可加入 `deepseek`。修改后重启 API 和任务 Worker。新建任务使用新的个人选择；已有任务保留创建时的服务快照。停用服务后，该服务的任务搜索请求也会被阻止。

| 服务商 | 原生接口 | 鉴权 |
| --- | --- | --- |
| [Tavily](https://docs.tavily.com/documentation/api-reference/endpoint/search) | POST `https://api.tavily.com/search` | Bearer Key |
| [Exa](https://exa.ai/docs/reference/search) | POST `https://api.exa.ai/search` | `x-api-key` |
| [Brave Search](https://api-dashboard.search.brave.com/documentation/guides/authentication) | GET `https://api.search.brave.com/res/v1/web/search` | `X-Subscription-Token` |
| [Serper](https://serper.dev/) | POST `https://google.serper.dev/search` | `X-API-KEY` |
| [博查](https://open.bochaai.com/) | POST `https://api.bochaai.com/v1/web-search` | Bearer Key |

Tavily 和 Exa 可返回正文；Brave、Serper、博查的搜索摘要不会冒充网页原文。搜索结果继续进入原有证据与引用校验流程。
