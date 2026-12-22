"""生成和恢复单轮任务的配置快照。快照由任务服务写入 processing_runs，密钥由执行时配置提供。
生成任务的时候生成快照，提交任务的时候把快照提交到表中"""
from pydantic import HttpUrl, TypeAdapter

from src.sources.settings import CrawlSettings
from src.workflow.settings import FilterSettings


def snapshot_settings(crawl, settings):
    crawl = crawl.model_copy(update={"newsnow": crawl.newsnow.model_copy(update={
        "api_url": TypeAdapter(HttpUrl).validate_python(crawl.newsnow.api_url)})})
    snapshot = {
        "crawl": crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}}),
        "filter": settings.model_dump(mode="json"),
    }
    return snapshot

def restore_crawl_settings(snapshot, crawl):
    """直接校验来源快照字段，避免 BaseSettings 重新应用环境变量改写任务来源。"""
    if snapshot.keys() - CrawlSettings.model_fields.keys():
        raise ValueError("采集快照包含已移除或未知的配置，请按当前配置新建任务")
    restored_crawl = crawl.model_copy(update={key: TypeAdapter(CrawlSettings.model_fields[key].annotation).validate_python(value)
        for key, value in snapshot.items()})
    restored_crawl.unique_ids()
    restored_crawl.newsnow.headers = crawl.newsnow.headers
    return restored_crawl


def restore_settings(snapshot, crawl, settings):
    filter_snapshot = snapshot["filter"]
    if filter_snapshot.keys() - FilterSettings.model_fields.keys():
        raise ValueError("任务快照包含已移除的筛选配置，请按当前配置新建任务")
    restored_crawl = restore_crawl_settings(snapshot["crawl"], crawl)
    restored = settings.model_copy(update={
        **filter_snapshot,
        "keyword": type(settings.keyword).model_validate(filter_snapshot["keyword"]),
    })
    return restored_crawl, restored
