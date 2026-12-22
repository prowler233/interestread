"""服务器默认模型、预算和提示词；不读取用户凭据或连接端点。"""
from pathlib import Path
import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from src.llm.client import ServerAISettings

ROOT = Path(__file__).resolve().parents[2] / "config"


class RuntimeSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    max_turns: int = Field(default=60, ge=1, le=100)
    recursion_limit: int = Field(default=120, ge=1, le=500)
    max_replans: int = Field(default=3, ge=0, le=10)
    max_reflections: int = Field(default=2, ge=1, le=5)
    token_budget: int | None = Field(default=None, ge=1000, le=2000000)
    cost_budget_usd: float | None = Field(default=None, gt=0, le=100)
    input_price_per_million: float | None = Field(default=None, ge=0)
    output_price_per_million: float | None = Field(default=None, ge=0)
    deadline_seconds: int = Field(default=2400, ge=10, le=7200)
    model_timeout: float = Field(default=120, gt=0, le=600)
    tool_timeout: float = Field(default=15, gt=0, le=120)
    hook_timeout: float = Field(default=5, gt=0, le=60)
    model_retries: int = Field(default=2, ge=0, le=3)
    format_retries: int = Field(default=1, ge=0, le=3)
    tool_retries: int = Field(default=1, ge=0, le=3)
    trace_retention_days: int = Field(default=30, ge=1, le=365)
    retry_initial_seconds: float = Field(default=1, ge=0, le=30)
    retry_max_seconds: float = Field(default=30, ge=0, le=300)
    max_resumes: int = Field(default=3, ge=0, le=20)
    no_progress_limit: int = Field(default=3, ge=1, le=20)
    completion_retries: int = Field(default=2, ge=0, le=5)
    max_collection_calls: int = Field(default=8, ge=0, le=20)
    collection_timeout: float = Field(default=120, gt=0, le=600)
    candidate_batch_size: int = Field(default=20, ge=1, le=60)

    @model_validator(mode="after")
    def require_prices_for_cost_limit(self):
        if self.cost_budget_usd is not None and (
                self.input_price_per_million is None or self.output_price_per_million is None):
            raise ValueError("设置费用预算时必须配置输入和输出单价")
        return self


class ContextSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    max_context_chars: int = Field(default=320000, ge=8000, le=2000000)
    max_tool_chars: int = Field(default=10000, ge=1000, le=30000)
    context_window_tokens: int | None = Field(default=None, ge=4096)
    overflow_retries: int = Field(default=1, ge=0, le=3)
    trim_threshold_tokens: int = Field(default=64000, ge=512, le=1000000)
    summary_max_chars: int = Field(default=2000, ge=256, le=4000)
    keep_recent_tool_results: int = Field(default=3, ge=1, le=20)
    micro_compact_min_chars: int = Field(default=2000, ge=256, le=10000)


class PhasePromptFiles(BaseModel):
    """各阶段提示词路径；内容在创建任务时读取并保存。"""
    model_config = ConfigDict(extra="forbid")
    planning: Path = ROOT / "prompts/planning.txt"
    executing: Path = ROOT / "prompts/executing.txt"
    reflecting: Path = ROOT / "prompts/reflecting.txt"
    replanning: Path = ROOT / "prompts/replanning.txt"
    synthesis: Path = ROOT / "prompts/synthesis.txt"


class AgentSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ROOT.parent / ".env", env_prefix="AGENT_",
        extra="ignore", env_nested_delimiter="__", hide_input_in_errors=True)
    ai: ServerAISettings = Field(default_factory=ServerAISettings)
    runtime: RuntimeSettings = Field(default_factory=RuntimeSettings)
    context: ContextSettings = Field(default_factory=ContextSettings)
    prompt_file: Path = ROOT / "prompts/common.txt"
    phase_prompt_files: PhasePromptFiles = Field(default_factory=PhasePromptFiles)

    def read_prompts(self):
        """统一读取通用与阶段提示词，禁止空内容进入任务快照。"""
        def read(path):
            resolved = path if path.is_absolute() else ROOT / path
            text = resolved.read_text(encoding="utf-8").strip()
            if not text:
                raise ValueError(f"Agent 提示词不能为空：{resolved.name}")
            return text
        return read(self.prompt_file), {
            phase: read(path) for phase, path in self.phase_prompt_files.model_dump().items()}

    def effective_limits(self):
        """对外配置分层保存；向现有执行与持久化接口提供校验后的有效参数。"""
        return {**self.runtime.model_dump(mode="json"), **self.context.model_dump(mode="json")}

    @classmethod
    def settings_customise_sources(cls, settings_cls, init_settings, env_settings,
                                   dotenv_settings, file_secret_settings):
        return env_settings, dotenv_settings, init_settings, file_secret_settings


def load_agent_settings():
    path = ROOT / "agent.yaml"
    values = yaml.safe_load(path.read_text(encoding="utf-8")) if path.is_file() else {}
    if not isinstance(values, dict) or values.keys() - AgentSettings.model_fields.keys():
        raise ValueError("agent.yaml 格式无效或包含未知字段")
    return AgentSettings(**values)


def load_agent_snapshot(question):
    settings = load_agent_settings()
    ai = settings.ai
    if ai.provider != "codex" and not ai.models:
        raise ValueError("服务器尚未选择默认分析模型")
    prompt, phase_prompts = settings.read_prompts()
    prefix, start, tail = prompt.partition("【执行阶段调查方法开始】")
    _, end, suffix = tail.partition("【执行阶段调查方法结束】")
    phase_common = prefix + suffix if start and end else prompt
    from src.sources.settings import CrawlSettings
    crawl = CrawlSettings.load()
    collection = crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})
    # 纯服务器快照不推导个人凭据；由业务服务按数据库归属独立绑定分析/搜索。
    return {"question": question, "architecture": "plan_execute", "phase_protocol": "bounded_v1", "checkpoint_protocol": "redis_v1", "context_protocol": "threshold_v2", "collection_tool_protocol": "search_refresh_v2",
            "news_search_protocol": "terms_v2",
            "tool_result_protocol": "direct_v1",
            "content_output_protocol": "content_only_v1",
            "screening_protocol": "relevance_v1",
            "conclusion_protocol": "brief_v1",
            "presentation_protocol": "evidence_views_v1",
            "provider_search": None,
            "content_fetch": {"protocol": "content_v2", "public_provider": None},
            "limits": settings.effective_limits(), "collection": collection,
            "settings": settings.model_dump(mode="json", exclude={"ai", "prompt_file", "phase_prompt_files"}),
            "ai": ai.model_dump(mode="json"),
            "prompt": prompt, "phase_common": phase_common, "phase_prompts": phase_prompts}
