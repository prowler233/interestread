"""三类采集渠道统一配置：YAML 定义来源，.env 保存平台凭据。"""
import re
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, StringConstraints, TypeAdapter, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parent


class Source(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(min_length=1)
    name: str
    enabled: bool = True
    limit: int = Field(default=30, ge=1, le=100)


class NewsNowSource(Source):
    @property
    def adapter(self):
        return "newsnow"


class RAJSource(Source):
    url: HttpUrl

    @property
    def adapter(self):
        return "RAJ"


OpenCLIToken = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]*$")]
PlatformField = Literal[
    "id", "title", "url", "source_excerpt", "content", "author", "published_at",
    "source_updated_at", "rank", "version_summary",
]


class PlatformDetail(BaseModel):
    """已有平台适配器的只读详情命令；仅服务端配置，不接受模型指定命令。"""
    model_config = ConfigDict(extra="forbid")
    command: OpenCLIToken
    args: list[str]
    url_hosts: list[str] = Field(min_length=1)
    fields: dict[PlatformField, Annotated[str, StringConstraints(min_length=1)]]

    @model_validator(mode="after")
    def check_detail(self):
        if self.args.count("{url}") != 1 or any(
                ("{" in arg or "}" in arg) and arg != "{url}" for arg in self.args):
            raise ValueError("详情命令必须有一个独立的 {url} 参数，不接受其他占位符")
        for host in self.url_hosts:
            if host != host.lower() or "." not in host or any(c in host for c in "/:*@?#"):
                raise ValueError("详情主机须为小写完整域名，不接受通配符或 URL")
        if "content" not in self.fields:
            raise ValueError("详情命令必须映射 content 字段")
        return self


class PlatformSource(Source):
    site: OpenCLIToken
    command: OpenCLIToken
    args: list[str] = Field(default_factory=list)
    query: str | None = None
    fields: dict[PlatformField, Annotated[str, StringConstraints(min_length=1)]]
    max_limit: int = Field(default=100, ge=1, le=100)
    limit_flag: str | None = "--limit"
    query_key: OpenCLIToken | None = None
    url_template: str | None = None
    title_limit: int | None = Field(default=None, ge=1)
    detail: PlatformDetail | None = None

    @property
    def adapter(self):
        return "platforms"

    @property
    def needs_query(self):
        return "{query}" in self.args

    @model_validator(mode="after")
    def check_source(self):
        if self.limit > self.max_limit:
            raise ValueError("采集条数超出来源配置的上限")
        if self.args.count("{query}") > 1 or (self.query_key and not self.needs_query):
            raise ValueError("搜索覆盖键需要在 args 里配置一个独立的 {query} 参数")
        if "title" not in self.fields or ("url" not in self.fields and self.url_template is None):
            raise ValueError("来源必须映射 title，并映射 url 或配置 url_template")
        if self.url_template is not None:
            candidate_url = self.url_template.replace("{id}", "example")
            if (self.url_template.count("{id}") != 1 or "id" not in self.fields
                    or "{" in candidate_url or "}" in candidate_url):
                raise ValueError("url_template 需要一个 {id} 占位符及对应的 id 字段映射")
            url = TypeAdapter(HttpUrl).validate_python(candidate_url)
            if url.username or url.password:
                raise ValueError("链接模板不能包含账号信息")
        return self


class NewsNowSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = True
    api_url: HttpUrl = "https://newsnow.busiyi.world/api/s"
    headers: dict[str, str] = Field(default_factory=dict)
    sources: list[NewsNowSource] = Field(default_factory=list)


class PlatformSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = True
    timeout: float = Field(default=90, gt=0, le=600)
    sources: list[PlatformSource] = Field(default_factory=list)
    web_read_hosts: list[str] = Field(default_factory=list)

    @field_validator("web_read_hosts")
    @classmethod
    def exact_web_read_hosts(cls, hosts):
        for host in hosts:
            if not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z][a-z0-9-]*", host):
                raise ValueError("OpenCLI 网页阅读主机须为小写完整域名")
        return list(dict.fromkeys(hosts))


class RAJSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = True
    concurrency: int | None = Field(default=None, ge=1)
    feeds: list[RAJSource] = Field(default_factory=list)


class SourceCheckSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    baseline_dir: Path = ROOT.parent / ".state" / "source_checks"
    field_drop: float = Field(default=0.5, gt=0, le=1)
    count_ratio: float = Field(default=0.2, gt=0, lt=1)
    min_baseline_rows: int = Field(default=10, ge=1)


class CrawlSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="CRAWL_", env_file=ROOT.parent / ".env",
        env_file_encoding="utf-8", extra="ignore", hide_input_in_errors=True,
    )
    enabled: bool = True
    newsnow: NewsNowSettings = Field(default_factory=NewsNowSettings)
    RAJ: RAJSettings = Field(default_factory=RAJSettings)
    platforms: PlatformSettings = Field(default_factory=PlatformSettings)
    checks: SourceCheckSettings = Field(default_factory=SourceCheckSettings)
    timeout: float = Field(default=20, gt=0, le=120)
    retries: int = Field(default=2, ge=0, le=5)
    concurrency: int = Field(default=4, ge=1, le=32)
    interval: float = Field(default=1, ge=0)
    per_source_share: float = Field(default=0.2, gt=0, le=1,
                                    description="单个来源最多贡献的收录目标比例，避免少数来源独占名额。")
    min_source_quota: int = Field(default=3, ge=1, le=100,
                                  description="单个来源至少可贡献的收录条数，避免小目标被过度拆碎。")
    filter_window: int = Field(default=100, ge=1, le=1000,
                               description="旧任务快照兼容字段；当前在途水位由主题目标动态计算，不再使用固定窗口。")
    keyword_source_limit: int | None = Field(default=None, ge=1, le=1000,
                                             description="可选覆盖；默认按最终目标的小标题配额和关键词数动态计算 m。")
    keyword_page_size: int | None = Field(default=None, ge=1, le=100,
                                          description="可选覆盖；默认每页 5 条，不按最终有效上限截断原始翻页。")
    max_response_bytes: int = Field(default=5_000_000, ge=1024, le=20_000_000)
    user_agent: str = "InteretRead/0.1"
    public_content_cache_ttl: int = Field(default=3600, ge=0, le=604800,
                                          description="公开网页正文 Redis 缓存秒数，0 表示关闭缓存。")
    public_content_lock_seconds: float = Field(default=15.0, gt=0, le=120,
                                               description="公开网页跨用户抓取锁等待上限。")
    public_content_domain_concurrency: int = Field(default=2, ge=1, le=16,
                                                   description="同一公开域名的并发抓取上限。")
    user_content_cache_ttl: int = Field(default=3600, ge=0, le=604800,
                                        description="按用户隔离的网页正文缓存秒数。")
    local_fetch_window: int = Field(default=8, ge=1, le=32,
                                    description="每个 Workflow 同时等待设备回传的正文请求上限。")
    local_fetch_timeout: float = Field(default=15.0, ge=1, le=120,
                                       description="等待本机 Worker 读取 URL 的超时秒数。")
    local_collect_timeout: float = Field(default=30.0, ge=1, le=300,
                                         description="等待用户电脑返回 HTTP/Feed 来源采集结果的超时秒数。")
    local_fetch_fallback: bool = Field(default=False,
                                       description="兼容旧快照的字段；用户任务不再回退服务器抓取。")

    @classmethod
    def settings_customise_sources(
        cls, settings_cls, init_settings, env_settings, dotenv_settings, file_secret_settings
    ):
        # YAML 通过初始化参数传入；环境变量和 .env 优先。
        return env_settings, dotenv_settings, init_settings, file_secret_settings

    @model_validator(mode="after")
    def unique_ids(self):
        ids = [s.id for s in self.iter_sources()]
        if len(ids) != len(set(ids)):
            raise ValueError("来源 id 必须唯一")
        return self

    def iter_sources(self):
        for enabled, sources in (
            (self.newsnow.enabled, self.newsnow.sources),
            (self.RAJ.enabled, self.RAJ.feeds),
            (self.platforms.enabled, self.platforms.sources),
        ):
            for source in sources:
                yield source.model_copy(update={"enabled": self.enabled and enabled and source.enabled})

    @classmethod
    def load(cls, path: Path = ROOT / "crawl.yaml"):
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or data.keys() - cls.model_fields.keys():
            raise ValueError("采集 YAML 格式错误或包含未知字段")
        return cls(**data)
