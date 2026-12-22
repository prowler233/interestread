"""Native search protocols: pair request construction with result normalization."""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from email.utils import parsedate_to_datetime
from typing import Literal
from pydantic import AwareDatetime, BaseModel, Field, HttpUrl

SearchProvider = Literal['tavily', 'exa', 'brave', 'serper', 'bocha', 'deepseek']


def published_date(value):
    if not value:
        return None
    try:
        date = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except (TypeError, ValueError, AttributeError):
        try:
            date = parsedate_to_datetime(value)
        except (TypeError, ValueError, AttributeError, OverflowError):
            return None
    return date if date.tzinfo is not None else None


class SearchHit(BaseModel):
    title: str = Field(min_length=1)
    url: HttpUrl
    snippet: str = ''
    content: str = ''
    date: AwareDatetime | None = None


class SearchResponse(BaseModel):
    results: list[dict]


@dataclass(frozen=True)
class SearchRequest:
    endpoint: str
    payload: dict


class SearchAdapter(ABC):
    provider: str
    protocol: str
    endpoint: str
    fetch_endpoint: str | None = None
    method: str = 'POST'
    auth_header: str = 'Authorization'
    name: str = ''
    documentation: str = ''

    def headers(self, key: str) -> dict[str, str]:
        return {self.auth_header: 'Bearer ' + key if self.auth_header == 'Authorization' else key}

    @property
    def endpoints(self):
        return (self.endpoint, self.fetch_endpoint) if self.fetch_endpoint else (self.endpoint,)

    @abstractmethod
    def request(self, query: str, limit: int, *, need_content: bool) -> SearchRequest:
        pass

    @abstractmethod
    def hit(self, raw: dict) -> SearchHit:
        pass

    def response(self, raw: dict) -> SearchResponse:
        return SearchResponse.model_validate(raw)


class DeepSeekSearch(SearchAdapter):
    name = 'DeepSeek'
    provider = 'deepseek'
    protocol = 'deepseek_search'
    endpoint = 'https://api.deepseek.com/v1/tools/search'
    fetch_endpoint = 'https://api.deepseek.com/v1/tools/fetch'

    def request(self, query, limit, *, need_content):
        return SearchRequest(self.endpoint, {'query': query, 'count': limit, 'need_content': need_content})

    def hit(self, raw):
        return SearchHit.model_validate(raw)


class TavilySearch(SearchAdapter):
    name = 'Tavily'
    documentation = 'https://docs.tavily.com/documentation/api-reference/endpoint/search'
    provider = 'tavily'
    protocol = 'tavily_search'
    endpoint = 'https://api.tavily.com/search'

    def request(self, query, limit, *, need_content):
        return SearchRequest(self.endpoint, {'query': query, 'max_results': limit,
            'include_raw_content': need_content, 'include_answer': False})

    def hit(self, raw):
        date = published_date(raw.get('published_date'))
        return SearchHit.model_validate({'title': raw.get('title'), 'url': raw.get('url'),
            'snippet': raw.get('content') or '', 'content': raw.get('raw_content') or '', 'date': date})


class ExaSearch(SearchAdapter):
    provider, protocol, name = 'exa', 'exa_search', 'Exa'
    endpoint, auth_header = 'https://api.exa.ai/search', 'x-api-key'
    documentation = 'https://exa.ai/docs/reference/search'

    def request(self, query, limit, *, need_content):
        contents = {'highlights': True}
        if need_content:
            contents['text'] = True
        return SearchRequest(self.endpoint, {'query': query, 'numResults': limit, 'type': 'auto', 'contents': contents})

    def hit(self, raw):
        highlights = raw.get('highlights') or []
        if not isinstance(highlights, list) or any(not isinstance(item, str) for item in highlights):
            raise ValueError('Invalid search highlights')
        return SearchHit.model_validate({'title': raw.get('title'), 'url': raw.get('url'),
            'snippet': '\n'.join(highlights), 'content': raw.get('text') or '',
            'date': published_date(raw.get('publishedDate'))})


class BraveSearch(SearchAdapter):
    provider, protocol, name = 'brave', 'brave_search', 'Brave Search'
    endpoint = 'https://api.search.brave.com/res/v1/web/search'
    auth_header, method = 'X-Subscription-Token', 'GET'
    documentation = 'https://api-dashboard.search.brave.com/documentation/guides/authentication'

    def request(self, query, limit, *, need_content):
        return SearchRequest(self.endpoint, {'q': query, 'count': min(limit, 20), 'extra_snippets': True})

    def response(self, raw):
        if not isinstance(raw, dict) or 'error' in raw or not any(key in raw for key in ('web', 'query', 'type')):
            raise ValueError('Invalid Brave search response')
        return SearchResponse.model_validate({'results': (raw.get('web') or {}).get('results', [])})

    def hit(self, raw):
        return SearchHit.model_validate({'title': raw.get('title'), 'url': raw.get('url'),
            'snippet': raw.get('description') or ''})


class SerperSearch(SearchAdapter):
    provider, protocol, name = 'serper', 'serper_search', 'Serper（Google）'
    endpoint, auth_header = 'https://google.serper.dev/search', 'X-API-KEY'
    documentation = 'https://serper.dev/'

    def request(self, query, limit, *, need_content):
        return SearchRequest(self.endpoint, {'q': query, 'num': limit})

    def response(self, raw):
        if not isinstance(raw, dict) or 'error' in raw or not any(key in raw for key in ('organic', 'searchParameters')):
            raise ValueError('Invalid Serper search response')
        return SearchResponse.model_validate({'results': raw.get('organic', [])})

    def hit(self, raw):
        return SearchHit.model_validate({'title': raw.get('title'), 'url': raw.get('link'),
            'snippet': raw.get('snippet') or ''})


class BochaSearch(SearchAdapter):
    provider, protocol, name = 'bocha', 'bocha_search', '博查'
    endpoint = 'https://api.bochaai.com/v1/web-search'
    documentation = 'https://open.bochaai.com/'

    def request(self, query, limit, *, need_content):
        return SearchRequest(self.endpoint, {'query': query, 'count': limit, 'freshness': 'noLimit', 'summary': False})

    def response(self, raw):
        if not isinstance(raw, dict) or raw.get('code', 200) not in (0, 200):
            raise ValueError('Bocha search request failed')
        data = raw.get('data', raw)
        if not isinstance(data, dict) or 'webPages' not in data:
            raise ValueError('Invalid Bocha search response')
        return SearchResponse.model_validate({'results': (data.get('webPages') or {}).get('value', [])})

    def hit(self, raw):
        return SearchHit.model_validate({'title': raw.get('name'), 'url': raw.get('url'),
            'snippet': raw.get('snippet') or '', 'date': published_date(raw.get('datePublished'))})


ADAPTERS = {adapter.provider: adapter for adapter in
    (TavilySearch(), ExaSearch(), BraveSearch(), SerperSearch(), BochaSearch(), DeepSeekSearch())}


def search_adapter(provider: str) -> SearchAdapter:
    try:
        return ADAPTERS[provider]
    except KeyError:
        raise ValueError('搜索协议尚未支持') from None
