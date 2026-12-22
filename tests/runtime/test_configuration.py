"""Configuration ownership and removal of obsolete deployment settings."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from src.notifications.settings import MailSettings
from src.workflow.settings import FilterSystemSettings
from src.sources.settings import CrawlSettings, PlatformSource
from src.tasks.snapshots import restore_crawl_settings


class ConfigurationTests(TestCase):
    def test_opencli_rejects_unimplemented_overrides(self):
        from pydantic import ValidationError
        for option in ({'limit_flag': '--count'}, {'query_key': 'keyword'}):
            with self.subTest(option=option), self.assertRaises(ValidationError):
                PlatformSource(id='search', name='Search', site='example', command='search', **option)

    def test_removed_crawl_options_are_rejected_in_deployment_files(self):
        for option in ('checks: {}', 'public_content_cache_ttl: 3600',
                       'public_content_lock_seconds: 15', 'public_content_domain_concurrency: 2'):
            with self.subTest(option=option), TemporaryDirectory() as directory:
                path = Path(directory) / 'crawl.yaml'
                path.write_text(option + '\n', encoding='utf-8')
                with self.assertRaises(ValueError):
                    CrawlSettings.load(path)

    def test_old_snapshot_with_removed_options_is_rejected(self):
        crawl = CrawlSettings(_env_file=None)
        for option in ({'history_min_content_chars': 100}, {'scan_budget_ratio': 3},
                       {'min_scan_budget': 20}, {'filter_window': 8},
                       {'local_fetch_fallback': True}, {'checks': {}},
                       {'public_content_cache_ttl': 3600}):
            with self.subTest(option=option), self.assertRaises(ValueError):
                restore_crawl_settings({**crawl.model_dump(mode='json'), **option}, crawl)

    def test_old_keyword_threshold_is_rejected(self):
        from src.workflow.settings import KeywordSettings
        with self.assertRaises(ValueError):
            KeywordSettings(include=['example'], threshold=0.5)

    def test_disabled_mail_does_not_require_database_or_redis(self):
        with patch.dict(os.environ, {}, clear=True):
            settings = MailSettings(_env_file=None)
        self.assertFalse(settings.smtp_enabled)
        self.assertNotIn('database_url', MailSettings.model_fields)
        self.assertNotIn('redis_url', MailSettings.model_fields)

    def test_current_filter_file_rejects_obsolete_vector_settings(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'filter.yaml'
            path.write_text('search_max_terms: 4\nhybrid_enabled: true\n', encoding='utf-8')
            with self.assertRaises(ValueError):
                FilterSystemSettings.load(path)
