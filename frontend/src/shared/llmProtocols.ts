export type ModelProtocol = "openai_chat" | "openai_responses" | "anthropic" | "gemini" | "cohere";
export const protocolLabel = (protocol: string) => ({
  openai_chat: "OpenAI Chat Completions",
  openai_responses: "OpenAI Responses",
  anthropic: "Anthropic Messages",
  gemini: "Gemini GenerateContent",
  cohere: "Cohere Chat",
  deepseek_search: "DeepSeek 搜索",
  tavily_search: "Tavily 搜索",
  exa_search: "Exa 搜索",
  brave_search: "Brave Search",
  serper_search: "Serper（Google）",
  bocha_search: "博查搜索",
})[protocol] || protocol;

// Compatibility examples link to official documentation; available choices still come from the server catalog.
export const protocolExamples = [
  { protocol: "openai_chat", apis: [
    { name: "OpenAI", url: "https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create" },
    { name: "DeepSeek", url: "https://api-docs.deepseek.com/" },
    { name: "通义千问", url: "https://help.aliyun.com/en/model-studio/qwen-api-via-openai-chat-completions" },
  ] },
  { protocol: "openai_responses", apis: [
    { name: "OpenAI", url: "https://developers.openai.com/api/docs/guides/migrate-to-responses" },
    { name: "DeepSeek", url: "https://api-docs.deepseek.com/guides/responses_api/" },
  ] },
  { protocol: "anthropic", apis: [
    { name: "Claude", url: "https://platform.claude.com/docs/en/api/messages" },
    { name: "DeepSeek", url: "https://api-docs.deepseek.com/" },
  ] },
  { protocol: "gemini", apis: [
    { name: "Google Gemini", url: "https://ai.google.dev/api/generate-content" },
  ] },
  { protocol: "cohere", apis: [
    { name: "Cohere", url: "https://docs.cohere.com/v2/reference/chat" },
  ] },
];
