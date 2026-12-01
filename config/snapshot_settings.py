"""生成和恢复单轮任务的配置快照。快照由任务服务写入 processing_runs，密钥由执行时配置提供。
生成任务的时候生成快照，提交任务的时候把快照提交到表中"""
from pydantic import HttpUrl, TypeAdapter

from config.crawl_settings import CrawlSettings
from config.filter_settings import FilterSettings


def snapshot_settings(crawl, settings):
    crawl = crawl.model_copy(update={"newsnow": crawl.newsnow.model_copy(update={
        "api_url": TypeAdapter(HttpUrl).validate_python(crawl.newsnow.api_url)})})
    snapshot = {
        "crawl": crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}}),
        "filter": settings.model_dump(mode="json"),
    }
    return snapshot

def restore_settings(snapshot, crawl, settings):
    if snapshot["filter"].keys() - FilterSettings.model_fields.keys():
        raise ValueError("任务快照包含已移除的筛选配置，请按当前配置新建任务")
    restored_crawl = crawl.model_copy(update={key: TypeAdapter(CrawlSettings.model_fields[key].annotation).validate_python(value)
        for key, value in snapshot["crawl"].items()})
    restored_crawl.newsnow.headers = crawl.newsnow.headers
    restored = settings.model_copy(update={
        **snapshot["filter"],
        "keyword": type(settings.keyword).model_validate(snapshot["filter"]["keyword"]),
    })
    return restored_crawl, restored
