"""从已有来源配置推导允许能力；不另设 LLM 来源配置或适配器目录。"""
from typing import Literal

from pydantic import BaseModel

from config.crawl_settings import CrawlSettings
from config.snapshot_settings import restore_crawl_settings


class CollectionCapability(BaseModel):
    """对模型公开可用来源，不包含 URL、命令参数、请求头或登录凭据。"""
    source_id: str
    name: str
    channel: Literal["newsnow", "feed", "opencli"]
    supports_search: bool
    operation: Literal["search", "refresh"]
    limit: int


def authorized_crawl(crawl, owner_id):
    """当前只有系统范围可执行服务器 OpenCLI，个人订阅选择不构成平台授权。"""
    if owner_id is not None:
        remote = [s for s in crawl.platforms.sources if s.id.startswith("device-") and s.detail is None]
        return crawl.model_copy(update={"platforms": crawl.platforms.model_copy(update={
            "enabled": crawl.platforms.enabled and bool(remote), "sources": remote, "web_read_hosts": []})})
    return crawl


def snapshot_crawl(snapshot, owner_id):
    # 使用模型默认值承接缺省字段，快照字段由 restore_crawl_settings 逐项验证，不重新读取环境。
    crawl = restore_crawl_settings(snapshot, CrawlSettings.model_construct())
    return authorized_crawl(crawl, owner_id)


def collection_capabilities(crawl):
    channels = {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}
    return [CollectionCapability(source_id=source.id, name=source.name, channel=channels[source.adapter],
        supports_search=bool(getattr(source, "needs_query", False)),
        operation="search" if getattr(source, "needs_query", False) else "refresh", limit=min(source.limit, 20))
        for source in crawl.iter_sources() if source.enabled]


def executable_crawl(snapshot, current, owner_id):
    """当前配置只能撤回/缩小快照权限，不能为恢复中的任务增加来源或改换采集目标。"""
    frozen = snapshot_crawl(snapshot, owner_id)
    current = authorized_crawl(current, owner_id)
    active = {source.id: source for source in current.iter_sources() if source.enabled}

    def checked(sources):
        result = []
        for source in sources:
            live = active.get(source.id)
            # 地址、平台命令或字段映射变化后必须新建任务；名称与条数变化不扩大执行权限。
            allowed = (live is not None and live.adapter == source.adapter and
                source.model_dump(exclude={"name", "enabled", "limit"}) ==
                live.model_dump(exclude={"name", "enabled", "limit"}))
            if source.adapter == "newsnow" and str(frozen.newsnow.api_url) != str(current.newsnow.api_url):
                allowed = False
            result.append(source.model_copy(update={"enabled": source.enabled and allowed,
                "limit": min(source.limit, live.limit) if allowed else source.limit}))
        return result

    return frozen.model_copy(update={
        "newsnow": frozen.newsnow.model_copy(update={"sources": checked(frozen.newsnow.sources),
                                                     "headers": current.newsnow.headers}),
        "RAJ": frozen.RAJ.model_copy(update={"feeds": checked(frozen.RAJ.feeds)}),
        "platforms": frozen.platforms.model_copy(update={"sources": checked(frozen.platforms.sources)})})
