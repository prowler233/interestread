"""Choose one enabled, user-configured search service for a new investigation."""


def select_search_provider(enabled, default, configured, requested=None):
    if requested is not None:
        if requested not in enabled:
            raise ValueError('所选搜索服务已停用，请更换服务商')
        if requested not in configured:
            raise ValueError('请先为所选搜索服务保存个人 API Key')
        return requested
    order = list(dict.fromkeys([default, *enabled]))
    return next((provider for provider in order if provider in enabled and provider in configured), None)
