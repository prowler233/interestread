import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import httpx
from pydantic import SecretStr
from src.llm.client import ProviderConnection
from src.llm.settings import SearchSettings
from src.news.web_search import request_provider, TAVILY_ENDPOINT, SEARCH_ENDPOINT
from src.reports.source_labels import platform_label


class TavilyTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_request_and_key(self):
        store = SimpleNamespace(limits={}, mark_external_cost_unknown=AsyncMock())
        def respond(request):
            self.assertEqual(str(request.url), TAVILY_ENDPOINT)
            self.assertEqual(request.headers['Authorization'], 'Bearer fixture-key')
            return httpx.Response(200, json={'results': []})
        connection = ProviderConnection(url=TAVILY_ENDPOINT, api_key=SecretStr('fixture-key'))
        with patch('src.news.web_search.resolve_search_connection', AsyncMock(return_value=connection)):
            result = await request_provider(store, TAVILY_ENDPOINT, {'query': 'test', 'max_results': 5},
                                            transport=httpx.MockTransport(respond))
            self.assertEqual(result, {'results': []})
            with self.assertRaises(ValueError):
                await request_provider(store, SEARCH_ENDPOINT, {'query': 'test'})

    def test_configuration_and_platform_labels(self):
        self.assertEqual(SearchSettings(provider='tavily').provider, 'tavily')
        self.assertEqual(platform_label('device-6200927dbdc144fb8eddd76ddf3533fc-bilibili.search'), '哔哩哔哩')
