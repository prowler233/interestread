import unittest
from pydantic import ValidationError
from src.news.search_adapters import search_adapter
from src.news.search_selection import select_search_provider
from src.llm.settings import SearchSettings


class SearchAdapterTests(unittest.TestCase):
    def test_native_methods_authentication_and_parameters(self):
        expected = {
            'tavily': ('POST', 'Authorization', 'Bearer key', 'query', 'max_results'),
            'exa': ('POST', 'x-api-key', 'key', 'query', 'numResults'),
            'brave': ('GET', 'X-Subscription-Token', 'key', 'q', 'count'),
            'serper': ('POST', 'X-API-KEY', 'key', 'q', 'num'),
            'bocha': ('POST', 'Authorization', 'Bearer key', 'query', 'count'),
        }
        for provider, (method, header, secret, query, limit) in expected.items():
            with self.subTest(provider=provider):
                adapter = search_adapter(provider)
                self.assertEqual(adapter.method, method)
                self.assertEqual(adapter.headers('key'), {header: secret})
                payload = adapter.request('新闻', 5, need_content=True).payload
                self.assertEqual((payload[query], payload[limit]), ('新闻', 5))
                self.assertNotIn('key', payload.values())

    def test_native_response_envelopes_and_content_boundaries(self):
        samples = {
            'exa': {'results': [{'title': '公告', 'url': 'https://example.org', 'highlights': ['原文片段'], 'text': '原文全文'}]},
            'brave': {'web': {'results': [{'title': '公告', 'url': 'https://example.org', 'description': '摘要'}]}},
            'serper': {'organic': [{'title': '公告', 'link': 'https://example.org', 'snippet': '摘要'}]},
            'bocha': {'code': 200, 'data': {'webPages': {'value': [{'name': '公告', 'url': 'https://example.org', 'snippet': '摘要', 'summary': '生成的总结'}]}}},
        }
        for provider, raw in samples.items():
            with self.subTest(provider=provider):
                adapter = search_adapter(provider)
                hit = adapter.hit(adapter.response(raw).results[0])
                self.assertEqual(hit.title, '公告')
                self.assertEqual(hit.content, '原文全文' if provider == 'exa' else '')

    def test_bad_envelopes_do_not_look_like_empty_successes(self):
        for provider in ('brave', 'serper', 'bocha'):
            with self.subTest(provider=provider), self.assertRaises(ValueError):
                search_adapter(provider).response({'error': 'invalid key'})

    def test_selection_respects_personal_choice_and_enabled_services(self):
        enabled = ['tavily', 'exa', 'brave']
        configured = {'tavily', 'exa'}
        self.assertEqual(select_search_provider(enabled, 'brave', configured), 'tavily')
        self.assertEqual(select_search_provider(enabled, 'brave', configured, 'exa'), 'exa')
        self.assertIsNone(select_search_provider(enabled, 'brave', set()))
        for requested in ('brave', 'serper'):
            with self.subTest(provider=requested), self.assertRaises(ValueError):
                select_search_provider(enabled, 'brave', configured, requested)

    def test_server_allowlist_controls_credential_choices(self):
        settings = SearchSettings(provider='tavily', providers=['tavily', 'exa'])
        self.assertTrue(settings.supports('exa'))
        self.assertFalse(settings.supports('brave'))
        self.assertFalse(SearchSettings(enabled=False).supports('tavily'))
        with self.assertRaises(ValueError):
            SearchSettings(provider='tavily', providers=['exa'])

    def test_tavily_uses_native_request_and_normalizes_results(self):
        adapter = search_adapter('tavily')
        request = adapter.request('召回', 5, need_content=True)
        self.assertEqual(request.endpoint, 'https://api.tavily.com/search')
        self.assertEqual(request.payload, {'query': '召回', 'max_results': 5,
            'include_raw_content': True, 'include_answer': False})
        hit = adapter.hit({'title': '公告', 'url': 'https://example.org/news', 'content': '搜索摘要',
            'raw_content': '原文正文', 'published_date': 'Tue, 11 Mar 2025 17:00:00 GMT'})
        self.assertEqual((hit.snippet, hit.content), ('搜索摘要', '原文正文'))
        self.assertEqual(hit.date.year, 2025)

    def test_deepseek_keeps_its_existing_protocol(self):
        adapter = search_adapter('deepseek')
        self.assertEqual(adapter.request('test', 3, need_content=False).payload,
            {'query': 'test', 'count': 3, 'need_content': False})
        self.assertEqual(adapter.hit({'title': 'Test', 'url': 'https://example.org', 'snippet': '摘要'}).snippet, '摘要')

    def test_bad_results_and_unknown_protocols_are_rejected(self):
        with self.assertRaises(ValueError):
            search_adapter('unknown')
        with self.assertRaises(ValidationError):
            search_adapter('tavily').response({'results': 'invalid'})
        with self.assertRaises(ValidationError):
            search_adapter('tavily').hit({'title': '', 'url': 'bad'})
