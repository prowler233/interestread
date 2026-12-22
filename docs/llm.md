# 统一模型接口与个人凭据

模型请求和响应都由同一个协议适配器处理。系统自己维护适配实现，不依赖 LiteLLM。

## 配置边界

- `config/llm.yaml`：服务商部署、精确模型白名单、协议、端点和输出能力；不存在时采用版本化的 `llm.example.yaml`。
- `config/agent.yaml`：服务器默认分析服务商、模型顺序、预算、超时和提示词。
- PostgreSQL `user_credentials`：按用户、`analysis/search` 用途、服务商保存加密 API Key。模型目录及端点不入此表。
- `USER_CREDENTIALS_ENCRYPTION_KEY`：部署环境或根目录 `.env` 中的 Fernet 主密钥，由 API、worker 使用同一值；数据库备份必须与主密钥分开保管。不要直接替换已有主密钥，否则旧凭据无法解密。
- 全局 AI Key/URL 入口已删除，服务器模型设置拒绝 `url/api_key` 字段。运行时连接仅由模型目录和本人数据库凭据组合，不从环境变量读取 AI Key。数据库/Redis/SMTP 连接与加密主密钥仍为服务器配置。

新部署先执行 `uv sync` 和 `uv run alembic upgrade head`，创建账户后配置主密钥并通过凭据接口分别保存 Key。旧部署执行 `uv run python -m src.runtime.manage migrate-ai-credentials --username NAME --migrate`，将旧分析 Key 归属到明确账户，初始化并保留主密钥，核对入库后清理旧全局字段。迁移不覆盖已有冲突凭据，不把分析 Key 复制到搜索；只在旧文件确有独立搜索 Key 时分别入库。失败可重跑，临时文件不会输出密钥，原个人来源、关键词和邮箱保持不变。更新后重启未自动重载的 API/worker。

## 启用模型

复制示例为 `config/llm.yaml`，在指定服务商的 `models` 中填入实际账户可用的完整模型 ID。空数组表示没有开放模型，默认仅列入 `deepseek-flash`；其他平台都需要部署者明确开放。

```yaml
providers:
  deepseek:
    protocol: openai_chat
    endpoint: https://api.deepseek.com/beta/chat/completions
    models: [deepseek-flash]
    output_mode: tool
    strict_tools: true
    schema_omit_keywords: [minLength, maxLength, minItems, maxItems]
    extra_body:
      thinking: {type: disabled}
search:
  provider: deepseek
  enabled: true
```

示例包含 DeepSeek、OpenAI、Anthropic、Gemini、智谱、千问、豆包、Kimi/Moonshot、MiniMax、百度、混元、讯飞、硅基流动、xAI、Mistral、Groq、OpenRouter、Cohere、阶跃、Together、NVIDIA、Azure。它们是协议配置模板，不代表所有型号、地区、账户或端点已完成真实验收；管理员须按具体模型确认入口与结构化能力。Azure 的占位部署默认关闭。

`output_mode` 明确选择 `json_schema`、`tool`、`json_object` 或 `prompt_json`，并按协议校验兼容性。JSON/提示词模式只提供尽力生成，不能宣称原生严格 Schema。请求失败不会静默降级模式。`schema_omit_keywords` 由管理员显式声明服务商不接受的 Schema 约束；适配器只转换请求 Schema，Pydantic 返回校验仍保留完整约束。相同服务商模型能力不同时可配置独立部署 ID；该 ID 也是个人凭据中的服务商标识。

## 双向协议适配

| 协议 | 请求适配 | 响应适配 |
|---|---|---|
| openai_chat | messages、response_format 或结果工具、Token 参数、认证头 | choices、工具参数或正文、结束状态、用量 |
| openai_responses | input、text.format、max_output_tokens、store=false | output 中的正式文本、完成状态、用量 |
| anthropic | 独立 system、messages、工具或 output_config | text/tool_use 内容块、stop_reason、缓存及输出用量 |
| gemini | systemInstruction、contents、generationConfig、请求头 Key | candidates、正式 text、finishReason、含推理的输出用量 |
| cohere | messages、带 schema 的 response_format | message.content、finish_reason、usage.tokens |

`src/llm/models.py` 定义统一 `LLMRequest/LLMMessage/LLMResponse`。`src/llm/adapters.py` 中每个 `ProtocolAdapter` 同时实现 `build_request` 与 `parse_response`。新增协议时实现这两个方法并注册，不在业务服务中判断服务商。

当前统一范围是非流式文本及调查所需的结构化输出；不包含图片/音频生成、嵌入、企业云 IAM 签名或流式增量协议。开源模型可通过目录中显式配置的兼容托管服务接入。

统一返回 `content/usage/model/provider/finish_reason/request_id`；推理内容不混入正式结果，未知用量不填零。拒答、截断、重复/错误工具和异常包络会被拒绝。HTTP 单次请求不自行重试、不跟随重定向，并限制响应大小；错误状态沿用 Runtime 分类与退避。

上层继续使用 `AIClient.call_once(payload, OutputModel)`，或 `complete(payload, OutputModel, check=...)` 取得经过 Pydantic 和业务规则校验的对象。Agent Runtime 继续管理预算、轮数、重试、检查点及引用，不另造循环。

## 用户接口

所有凭据接口只接受本人的登录会话，共享 API Key 不能管理个人凭据。

| 接口 | 作用 |
|---|---|
| GET /api/llm/models | 返回服务器允许的模型和输出方式，不返回端点或 Key |
| PUT /api/me/credentials/analysis/{provider} | 保存或轮换本人的分析 Key，正文仅含 api_key |
| PUT /api/me/credentials/search/deepseek | 单独保存搜索 Key |
| GET /api/me/credentials | 查看本人已配置的用途、服务商和更新时间，无明文读取接口 |
| DELETE /api/me/credentials/{purpose}/{provider} | 幂等删除本人相应凭据 |
| GET /api/me/settings | 同时提供模型目录与安全凭据状态摘要 |

新建 Agent 任务可提交 `analysis_provider` 和 `analysis_model`，只能选择服务器白名单中的模型。省略时使用 `agent.yaml` 默认选择。Workflow 不接受这两个字段。

分析 Key 必需；搜索 Key 可独立缺省，缺省时只隐藏搜索及相应公开正文读取能力，不阻止其他调查工具。搜索目前仍仅支持既有 DeepSeek Search/Fetch API；这与分析模型的服务商无关，未来搜索协议需要单独接入，不能从 LLM 兼容性推断。

任务只保存所选模型、协议指纹和能力，不保存 Key。执行归属来自数据库父任务，每次模型/搜索请求重新读取相应用途的凭据并核对当前权限。删除、轮换、禁用账户和模型撤回影响后续外部请求；已经完成的工具结果仍复用既有幂等和恢复机制。

系统范围不具有用户的远程分析/搜索 Key；原来依赖全局 Key 的任务需登录本人账户后新建，原快照和已保存结果不改写。无需 API Key 的既有系统 Codex 模式及系统 Workflow 继续沿用原边界。旧个人分析快照也不自动改写为新协议。端点或协议变化时拒绝旧目标；增加其他模型不会扩大已创建任务的模型范围。

## 协议依据与验证

主要参考 [OpenAI Responses](https://developers.openai.com/api/reference/resources/responses/methods/create)、[Anthropic Messages](https://platform.claude.com/docs/en/api/messages)、[Gemini generateContent](https://ai.google.dev/api/generate-content)、[Cohere Chat V2](https://docs.cohere.com/v2/reference/chat)、[DeepSeek 工具调用](https://api-docs.deepseek.com/guides/tool_calls/)、[千问兼容接口](https://help.aliyun.com/zh/model-studio/compatibility-of-openai-with-dashscope)。

`PYTHONPATH=.:tests uv run python -m unittest test_llm -q` 覆盖五类协议、四种输出方式、错误/截断/拒答、用量归一化、服务端白名单、跨用户隔离、用途分离、轮换撤销、HTTP 任务快照及迁移保护。使用模拟 HTTP 和隔离 PostgreSQL，不代表真实平台服务验收。

本轮验证：完整 unittest 共 212 项通过；末次归属检查加固后的模型/搜索专项 24 项通过。实际开发库已升级到 `20261204_16`。后续配置收尾已将旧 DeepSeek 分析 Key 加密迁入唯一账户 admin 的 analysis 凭据，已初始化主密钥并清理实际 .env/agent.yaml 旧字段。未发现独立搜索 Key，search 仍未配置；已核对原 9 个来源和 2 条关键词规则保留，未调用付费服务。
