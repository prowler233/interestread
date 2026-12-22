"""统一模型协议与个人凭据隔离；仅用模拟服务和隔离数据库。"""
import copy
import json
import os
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from cryptography.fernet import Fernet
from pydantic import BaseModel, ConfigDict, SecretStr, Field
from sqlalchemy import select, update

from src.analysis.settings import load_agent_settings
from src.llm.settings import LLMSettings, ProviderSettings, load_llm_settings
from src.llm.client import AIClient, AISettings, strict_schema
from src.llm.adapters import UnifiedLLMClient, encode_request, decode_response
from src.llm.models import LLMMessage, LLMRequest
from src.db.tables import user_credentials, processing_runs
from src.accounts.credentials import read_credential, CredentialUnavailable
from src.analysis.providers import configure_analysis, execution_settings
from src.tasks.runs import submit_run
from tests.accounts.test_accounts import AccountDatabaseFixture


class Result(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    answer: str


def request():
    return LLMRequest(model="fixture", messages=[LLMMessage(role="system", content="规则"),
        LLMMessage(role="user", content="问题")], response_schema=strict_schema(Result))


def profile(protocol="openai_chat", mode="json_schema", **kwargs):
    return ProviderSettings(**{"protocol": protocol, "endpoint": "https://models.example/v1",
                               "models": ["fixture"], "output_mode": mode, **kwargs})


class UnifiedProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def test_duplicate_submissions_only_accept_identical_results(self):
        from src.llm.adapters import StructuredSubmissionError
        def call(arguments):
            return {"function": {"name": "submit_result", "arguments": arguments}}
        data = {"choices": [{"finish_reason": "tool_calls", "message": {"tool_calls": [
            call('{"answer":"ok"}'), call('{ "answer": "ok" }')]}}]}
        self.assertEqual(json.loads(decode_response(data, request(), profile(mode="tool"), "fixture").content), {"answer": "ok"})
        data["choices"][0]["message"]["tool_calls"][1] = call('{"answer":"different"}')
        with self.assertRaises(StructuredSubmissionError):
            decode_response(data, request(), profile(mode="tool"), "fixture")

    async def test_protocols_share_input_output_and_preserve_real_usage(self):
        cases = [
            ("openai_chat", "json_schema", {"choices": [{"finish_reason": "stop", "message": {"content": '{"answer":"ok"}'}}],
                 "usage": {"prompt_tokens": 12, "completion_tokens": 3}}),
            ("openai_chat", "tool", {"choices": [{"finish_reason": "tool_calls", "message": {"tool_calls": [
                 {"function": {"name": "submit_result", "arguments": '{"answer":"ok"}'}}]}}],
                 "usage": {"prompt_tokens": 12, "completion_tokens": 3}}),
            ("openai_chat", "json_object", {"choices": [{"finish_reason": "stop", "message": {"content": '{"answer":"ok"}'}}]}),
            ("openai_chat", "prompt_json", {"choices": [{"finish_reason": "stop", "message": {"content": '{"answer":"ok"}'}}]}),
            ("openai_responses", "json_schema", {"status": "completed", "output": [
                 {"type": "reasoning"}, {"type": "message", "content": [{"type": "output_text", "text": '{"answer":"ok"}'}]}],
                 "usage": {"input_tokens": 12, "output_tokens": 3}}),
            ("anthropic", "tool", {"stop_reason": "tool_use", "content": [{"type": "thinking", "thinking": "私有"},
                 {"type": "tool_use", "name": "submit_result", "input": {"answer": "ok"}}],
                 "usage": {"input_tokens": 8, "cache_read_input_tokens": 4, "output_tokens": 3}}),
            ("anthropic", "json_schema", {"stop_reason": "end_turn", "content": [{"type": "text", "text": '{"answer":"ok"}'}]}),
            ("cohere", "json_schema", {"finish_reason": "COMPLETE", "message": {
                 "content": [{"type": "text", "text": '{"answer":"ok"}'}]},
                 "usage": {"tokens": {"input_tokens": 12, "output_tokens": 3}}}),
            ("gemini", "json_schema", {"candidates": [{"finishReason": "STOP", "content": {"parts": [
                 {"thought": True, "text": "私有"}, {"text": '{"answer":"ok"}'}]}}],
                 "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 2, "thoughtsTokenCount": 1}}),
        ]
        for protocol, mode, reply in cases:
            with self.subTest(protocol=protocol, mode=mode):
                seen = []
                def respond(req):
                    seen.append(req)
                    self.assertNotIn("fixture-secret", req.url.query.decode())
                    return httpx.Response(200, json=reply)
                result = await UnifiedLLMClient("fixture", profile(protocol, mode), SecretStr("fixture-secret"),
                    transport=httpx.MockTransport(respond)).call_once(request())
                self.assertEqual(Result.model_validate_json(result.content).answer, "ok")
                self.assertEqual(result.provider, "fixture")
                self.assertNotIn("私有", result.content)
                if "usage" in reply or "usageMetadata" in reply:
                    self.assertEqual(result.usage, {"prompt_tokens": 12, "completion_tokens": 3})
                else:
                    self.assertEqual(result.usage, {})
                body = json.loads(seen[0].content)
                self.assertNotIn("fixture-secret", str(body))
                if protocol == "gemini":
                    self.assertTrue(seen[0].url.path.endswith("/models/fixture:generateContent"))
                    self.assertIn("responseJsonSchema", body["generationConfig"])
                elif protocol == "openai_responses":
                    self.assertFalse(body["store"])
                elif protocol == "anthropic":
                    self.assertNotIn("system", [m["role"] for m in body["messages"]])

    def test_schema_conversion_preserves_business_names_and_original_constraints(self):
        class NamedFields(BaseModel):
            title: str = Field(min_length=3)
            default: str
            minLength: str
        schema = strict_schema(NamedFields)
        self.assertEqual(set(schema["properties"]), {"title", "default", "minLength"})
        self.assertEqual(schema["properties"]["title"]["minLength"], 3)
        r = request().model_copy(update={"response_schema": schema})
        p = profile(schema_omit_keywords=["minLength"])
        _, _, body = encode_request(r, p, "secret")
        translated = body["response_format"]["json_schema"]["schema"]
        self.assertIn("minLength", translated["properties"])
        self.assertNotIn("minLength", translated["properties"]["title"])
        self.assertEqual(schema["properties"]["title"]["minLength"], 3)
        with self.assertRaises(ValueError):
            NamedFields(title="x", default="a", minLength="b")

    def test_refusal_truncation_wrong_tool_and_missing_usage(self):
        invalid = [
            (profile(), {"choices": [{"finish_reason": "length", "message": {"content": "{}"}}]}),
            (profile(), {"choices": [{"finish_reason": "stop", "message": {"refusal": "no", "content": "{}"}}]}),
            (profile(mode="tool"), {"choices": [{"finish_reason": "tool_calls", "message": {"tool_calls": [
                {"function": {"name": "other", "arguments": "{}"}}]}}]}),
            (profile("openai_responses"), {"status": "incomplete", "output": []}),
            (profile("anthropic", "tool"), {"stop_reason": "max_tokens", "content": []}),
            (profile("gemini"), {"candidates": [{"finishReason": "SAFETY"}]}),
        ]
        for p, data in invalid:
            with self.subTest(protocol=p.protocol), self.assertRaises(ValueError):
                decode_response(data, request(), p, "fixture")

    async def test_no_redirect_no_internal_retry_and_http_classification(self):
        import gzip
        compressed = UnifiedLLMClient("fixture", profile(), SecretStr("key"),
            transport=httpx.MockTransport(lambda req: httpx.Response(429,
                headers={"Content-Encoding": "gzip"},
                content=gzip.compress(b'{"error":{"code":"rate_limit"}}'))))
        with self.assertRaises(httpx.HTTPStatusError) as compressed_error:
            await compressed.call_once(request())
        self.assertEqual(compressed_error.exception.response.json()["error"]["code"], "rate_limit")
        calls = []
        def respond(req):
            calls.append(req)
            return httpx.Response(429, headers={"Retry-After": "2"}, json={"error": {"code": "rate_limit"}})
        client = UnifiedLLMClient("fixture", profile(), SecretStr("key"), transport=httpx.MockTransport(respond))
        with self.assertRaises(httpx.HTTPStatusError) as error:
            await client.call_once(request())
        from src.analysis.agent.retry import classify_error
        self.assertEqual(classify_error(error.exception).kind, "transient")
        self.assertEqual(len(calls), 1)
        redirect = UnifiedLLMClient("fixture", profile(), SecretStr("key"),
            transport=httpx.MockTransport(lambda req: httpx.Response(302, headers={"Location": "https://evil.example"})))
        with self.assertRaises(httpx.HTTPStatusError):
            await redirect.call_once(request())

    async def test_existing_ai_client_keeps_pydantic_business_validation_and_format_repair(self):
        catalog = LLMSettings(providers={"fixture": profile()})
        settings = AISettings(provider="fixture", models=["fixture"], interface_protocol="unified_v1",
            targets=[catalog.target("fixture", "fixture")], api_key=SecretStr("secret"))
        calls = []
        def respond(req):
            calls.append(req)
            return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {
                "content": '{"bad":1}' if len(calls) == 1 else '{"answer":"ok"}'}}]})
        with patch("src.llm.settings.load_llm_settings", return_value=catalog):
            result = await AIClient(settings, prompt="规则", transport=httpx.MockTransport(respond)).complete({}, Result)
        self.assertEqual(result.answer, "ok")
        self.assertEqual(len(calls), 2)

    def test_server_catalog_revocation_endpoint_change_and_reserved_fields(self):
        catalog = LLMSettings(providers={"fixture": profile()})
        target = catalog.target("fixture", "fixture")
        catalog.providers["fixture"].models.append("another")
        self.assertEqual(catalog.resolve(target).protocol, "openai_chat")
        catalog.providers["fixture"] = profile(endpoint="https://another.example/api")
        with self.assertRaises(ValueError):
            catalog.resolve(target)
        for kwargs in ({"endpoint": "http://evil.example"}, {"endpoint": "https://key@evil.example"},
                       {"extra_body": {"model": "other"}}, {"extra_body": {"auth": {"api_key": "secret"}}}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                ProviderSettings(**{"endpoint": "https://models.example/api", **kwargs})
        profiles = load_llm_settings().providers
        self.assertTrue({"openai", "anthropic", "gemini", "deepseek", "zhipu", "qwen", "doubao",
                         "moonshot", "minimax", "baidu", "hunyuan", "spark", "xai", "mistral", "groq"} <= profiles.keys())


class UserCredentialTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.enterContext(patch.dict(os.environ, {"USER_CREDENTIALS_ENCRYPTION_KEY": Fernet.generate_key().decode()}))
        self.owner = UUID((await self.register())["id"])
        self.auth = self.headers(await self.login())

    async def put(self, purpose="analysis", provider="deepseek", key="fixture-analysis"):
        return await self.client.put(f"/api/me/credentials/{purpose}/{provider}", json={"api_key": key}, headers=self.auth)

    async def test_encrypted_separate_purposes_ownership_rotation_and_deletion(self):
        for purpose, key in (("analysis", "fixture-analysis"), ("search", "fixture-search")):
            saved = await self.put(purpose, key=key)
            self.assertEqual(saved.status_code, 200, saved.text)
            self.assertNotIn(key, saved.text)
            self.assertEqual(saved.headers["Cache-Control"], "no-store")
        other = UUID((await self.register("bob"))["id"])
        other_auth = self.headers(await self.login("bob"))
        self.assertEqual((await self.client.get("/api/me/credentials", headers=other_auth)).json(), [])
        with self.assertRaises(CredentialUnavailable):
            await read_credential(self.sessions, other, "analysis", "deepseek")
        async with self.sessions() as session:
            rows = (await session.execute(select(user_credentials))).mappings().all()
        self.assertNotIn("fixture-analysis", str(rows))
        self.assertNotIn("fixture-search", str(rows))
        self.assertEqual((await read_credential(self.sessions, self.owner, "search", "deepseek")).get_secret_value(), "fixture-search")
        await self.put(key="rotated-key")
        self.assertEqual((await read_credential(self.sessions, self.owner, "analysis", "deepseek")).get_secret_value(), "rotated-key")
        # 其他用户删除自己的同名配置不会影响本人。
        await self.client.delete("/api/me/credentials/analysis/deepseek", headers=other_auth)
        self.assertEqual(len((await self.client.get("/api/me/credentials", headers=self.auth)).json()), 2)
        await self.client.delete("/api/me/credentials/search/deepseek", headers=self.auth)
        with self.assertRaises(CredentialUnavailable):
            await read_credential(self.sessions, self.owner, "search", "deepseek")

    async def test_missing_master_wrong_key_transplant_and_shared_token_rejected(self):
        self.assertEqual((await self.put()).status_code, 200)
        with patch.dict(os.environ, {"USER_CREDENTIALS_ENCRYPTION_KEY": ""}):
            response = await self.put(key="new-secret")
            self.assertEqual(response.status_code, 503)
            self.assertNotIn("new-secret", response.text)
        async with self.sessions.begin() as session:
            encrypted = (await session.execute(select(user_credentials.c.encrypted_key))).scalar_one()
            await session.execute(user_credentials.insert().values(user_id=self.owner, purpose="search", provider="deepseek",
                encrypted_key=encrypted, updated_at=__import__("src.db.database", fromlist=["now"]).now()))
        with self.assertRaises(CredentialUnavailable):
            await read_credential(self.sessions, self.owner, "search", "deepseek")
        denied = await self.client.get("/api/me/credentials", headers={"Authorization": "Bearer shared-business-key"})
        self.assertEqual(denied.status_code, 401)
        invalid = await self.client.put("/api/me/credentials/analysis/deepseek",
            json={"api_key": "secret", "endpoint": "https://evil.example"}, headers=self.auth)
        self.assertEqual(invalid.status_code, 422)
        self.assertNotIn("secret", invalid.text)

    async def test_new_task_snapshot_independent_search_and_parent_owned_execution(self):
        await self.put()
        analysis = {"ai": AISettings(provider="deepseek", models=["deepseek-flash"]).model_dump(
            mode="json", exclude={"url", "api_key"})}
        frozen = await configure_analysis(self.sessions, self.owner, analysis)
        self.assertIsNone(frozen["provider_search"])
        await self.put("search", key="fixture-search")
        frozen = await configure_analysis(self.sessions, self.owner, analysis)
        self.assertEqual(frozen["provider_search"], {"provider": "deepseek"})
        self.assertNotIn("fixture-", json.dumps(frozen))
        run = await submit_run(self.sessions, {"analysis": frozen}, owner_id=self.owner)
        settings = await execution_settings(self.sessions, run, frozen["ai"])
        self.assertEqual(settings.api_key.get_secret_value(), "fixture-analysis")
        # 相同任务恢复读取新凭据，不重写模型与协议快照。
        await self.put(key="rotated")
        self.assertEqual((await execution_settings(self.sessions, run, frozen["ai"])).api_key.get_secret_value(), "rotated")
        from src.news.web_search import resolve_search_connection
        from types import SimpleNamespace
        store = SimpleNamespace(owner_id=self.owner, sessions=self.sessions, run_id=run, snapshot=frozen)
        self.assertEqual((await resolve_search_connection(store)).api_key.get_secret_value(), "fixture-search")
        # 即使内存归属尚未初始化，也必须从数据库父任务取得本人搜索 Key。
        store.owner_id = None
        self.assertEqual((await resolve_search_connection(store)).api_key.get_secret_value(), "fixture-search")
        await self.client.delete("/api/me/credentials/search/deepseek", headers=self.auth)
        with self.assertRaises(CredentialUnavailable):
            await resolve_search_connection(store)
        await self.client.delete("/api/me/credentials/analysis/deepseek", headers=self.auth)
        with self.assertRaises(CredentialUnavailable):
            await execution_settings(self.sessions, run, frozen["ai"])

    async def test_http_task_creation_requires_personal_key_and_never_snapshots_it(self):
        body = {"task_type": "agent", "question": "调查测试"}
        missing = await self.client.post("/api/runs", json=body, headers=self.auth)
        self.assertEqual(missing.status_code, 422, missing.text)
        await self.put()
        response = await self.client.post("/api/runs", json=body, headers=self.auth)
        self.assertEqual(response.status_code, 202, response.text)
        run_id = UUID(response.json()["run_id"])
        async with self.sessions() as session:
            saved = (await session.execute(select(processing_runs.c.config_snapshot).where(processing_runs.c.id == run_id))).scalar_one()
        self.assertEqual(saved["analysis"]["ai"]["interface_protocol"], "unified_v1")
        self.assertNotIn("fixture-analysis", json.dumps(saved))
        wrong = await self.client.post("/api/runs", json={**body, "analysis_provider": "openai",
            "analysis_model": "not-allowed"}, headers=self.auth)
        self.assertEqual(wrong.status_code, 422)
        catalog = await self.client.get("/api/llm/models", headers=self.auth)
        self.assertEqual(catalog.status_code, 200)
        self.assertNotIn("endpoint", catalog.text)

    async def test_search_key_does_not_depend_on_analysis_provider(self):
        await self.put("search", key="search-only")
        self.assertEqual((await self.put("analysis", provider="openai", key="openai-only")).status_code, 200)
        catalog = load_llm_settings()
        catalog.providers["openai"].models = ["fixture"]
        source = {"ai": AISettings(provider="deepseek", models=["deepseek-flash"]).model_dump(
            mode="json", exclude={"url", "api_key"})}
        with patch("src.analysis.providers.load_llm_settings", return_value=catalog):
            configured = await configure_analysis(self.sessions, self.owner, source, provider="openai", model="fixture")
            self.assertEqual(configured["provider_search"], {"provider": "deepseek"})
            run = await submit_run(self.sessions, {"analysis": configured}, owner_id=self.owner)
            settings = await execution_settings(self.sessions, run, configured["ai"])
            self.assertEqual(settings.api_key.get_secret_value(), "openai-only")
        self.assertNotIn("openai-only", json.dumps(configured))

    async def test_live_client_reloads_key_and_honors_revocation_before_http(self):
        from functools import partial
        from src.analysis.providers import execution_key
        await self.put()
        source = {"ai": AISettings(provider="deepseek", models=["deepseek-flash"]).model_dump(
            mode="json", exclude={"url", "api_key"})}
        frozen = await configure_analysis(self.sessions, self.owner, source)
        run = await submit_run(self.sessions, {"analysis": frozen}, owner_id=self.owner)
        settings = await execution_settings(self.sessions, run, frozen["ai"])
        seen = []
        def respond(req):
            seen.append(req.headers["Authorization"])
            return httpx.Response(200, json={"choices": [{"finish_reason": "tool_calls", "message": {"tool_calls": [
                {"function": {"name": "submit_result", "arguments": '{"answer":"ok"}'}}]}}]})
        client = AIClient(settings, prompt="规则", transport=httpx.MockTransport(respond),
            credential_loader=partial(execution_key, self.sessions, run, frozen["ai"]))
        await client.call_once({}, Result, "deepseek-flash")
        await self.put(key="rotated-live")
        await client.call_once({}, Result, "deepseek-flash")
        await self.client.delete("/api/me/credentials/analysis/deepseek", headers=self.auth)
        with self.assertRaises(CredentialUnavailable):
            await client.call_once({}, Result, "deepseek-flash")
        self.assertEqual(seen, ["Bearer fixture-analysis", "Bearer rotated-live"])

    async def test_migration_keeps_ciphertext_and_prevents_destructive_downgrade(self):
        from pathlib import Path
        from alembic import command
        from alembic.config import Config
        from sqlalchemy import inspect
        # MySQL 基线包含 user_credentials；不能按旧 MySQL 版本回退。
        self.assertEqual((await self.put()).status_code, 200)
        async with self.engine.begin() as connection:
            def downgrade(sync):
                config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
                config.attributes["connection"] = sync
                self.assertTrue(inspect(sync).has_table("user_credentials"))
                command.stamp(config, "head")
                with self.assertRaisesRegex(RuntimeError, "数据库包含业务数据"):
                    command.downgrade(config, "base")
            await connection.run_sync(downgrade)
        self.assertEqual((await read_credential(self.sessions, self.owner, "analysis", "deepseek")).get_secret_value(),
                         "fixture-analysis")

    async def test_system_scope_cannot_use_global_or_other_user_model_keys(self):
        await self.put()
        source = {"ai": AISettings(provider="deepseek", models=["deepseek-flash"]).model_dump(
            mode="json", exclude={"url", "api_key"})}
        with patch.dict(os.environ, {"FILTER_AI__API_KEY": "must-not-use-global"}):
            with self.assertRaisesRegex(CredentialUnavailable, "登录账户"):
                await configure_analysis(self.sessions, None, source)
            self.assertFalse(AISettings(provider="deepseek").api_key.get_secret_value())
            rejected = await self.client.post("/api/runs", json={"question": "system has no personal key"},
                headers={"Authorization": "Bearer shared-business-key"})
            self.assertEqual(rejected.status_code, 422)
        self.assertNotIn("must-not-use-global", rejected.text)
