"""公开错误须能独立解释、给出操作建议，并且不暴露原始异常或其他账户数据。"""
import importlib.util
import json
from pathlib import Path
import unittest
from uuid import uuid4
import httpx
from fastapi import HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select, text
from alembic.migration import MigrationContext
from alembic.operations import Operations

from config.api_settings import APISettings
from src.api.app import create_app
from src.contracts.errors import AppError, ErrorCode, CATALOG, classify_failure, error_info, stop_error
from src.tasks.failures import ProcessingError, save_run_failure
from src.db.tables import processing_errors, processing_runs
from src.db.database import now
from src.tasks.runs import begin_run, submit_run
import tests.analysis.test_agent_loop as fixtures


class CatalogTests(unittest.TestCase):
    def test_every_error_code_has_readable_reason_and_action(self):
        self.assertEqual(set(CATALOG), set(ErrorCode))
        for code in ErrorCode:
            info = error_info(code)
            self.assertTrue(info.title and info.message and info.suggestion)
            self.assertNotEqual(info.message, code)
        self.assertEqual(error_info("unknown-provider-private-message").code, ErrorCode.UNKNOWN)

    def test_known_provider_state_and_limit_errors_have_distinct_codes(self):
        self.assertEqual(classify_failure("HTTPStatusError", "run", 401), ErrorCode.MODEL_AUTH)
        self.assertEqual(classify_failure("HTTPStatusError", "run", 402), ErrorCode.MODEL_PAYMENT)
        self.assertEqual(classify_failure("OpenCliAuthError", "fetch"), ErrorCode.PLATFORM_LOGIN)
        self.assertEqual(classify_failure("CheckpointCorrupt"), ErrorCode.CORRUPT_STATE)
        self.assertEqual(stop_error("context_archive_budget").code, ErrorCode.CONTEXT_CAPACITY)
        self.assertNotEqual(stop_error("cost_budget").code, stop_error("token_budget").code)


class ApiErrorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = create_app(session_factory=object(), api_settings=APISettings(_env_file=None))
        class Body(BaseModel):
            question: str = Field(min_length=3)
        @app.get("/test/model")
        async def model_error():
            raise AppError(ErrorCode.MODEL_PAYMENT, status_code=503)
        @app.get("/test/internal")
        async def internal_error():
            raise RuntimeError("password=provider-secret internal database query")
        @app.get("/test/auth")
        async def auth_error():
            raise HTTPException(401, "用户名或密码错误", headers={"WWW-Authenticate": "Bearer"})
        @app.get("/test/opaque")
        async def opaque_error():
            raise HTTPException(503, "d03ba970301d4e359786d27c201f86bc")
        @app.post("/test/validate")
        async def validate(body: Body):
            return body
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://test")

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_typed_error_provides_reason_action_and_secondary_trace_reference(self):
        response = await self.client.get("/test/model")
        self.assertEqual(response.status_code, 503)
        data = response.json()
        self.assertEqual(data["error"]["code"], ErrorCode.MODEL_PAYMENT)
        self.assertIn("余额", data["detail"])
        self.assertIn("计费", data["error"]["suggestion"])
        self.assertEqual(response.headers["X-Trace-ID"], data["trace_id"])
        self.assertEqual(len(data["trace_id"]), 32)

    async def test_internal_exception_is_not_exposed_as_user_explanation(self):
        response = await self.client.get("/test/internal")
        self.assertEqual(response.status_code, 500)
        self.assertEqual(response.json()["error"]["code"], ErrorCode.UNKNOWN)
        for private in ("provider-secret", "internal database", "Traceback"):
            self.assertNotIn(private, response.text)

    async def test_http_headers_and_public_business_message_are_preserved(self):
        response = await self.client.get("/test/auth")
        self.assertEqual(response.headers["WWW-Authenticate"], "Bearer")
        self.assertEqual(response.json()["detail"], "用户名或密码错误")
        opaque = await self.client.get("/test/opaque")
        self.assertNotIn("d03ba970301d4e359786d27c201f86bc", opaque.text)
        self.assertTrue(opaque.json()["error"]["suggestion"])

    async def test_validation_error_is_chinese_and_does_not_echo_the_body(self):
        response = await self.client.post("/test/validate", json={"question": "x", "password": "private-input"})
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.json()["error"]["code"], ErrorCode.INVALID_INPUT)
        self.assertEqual(response.json()["detail"][0]["msg"], "输入内容过短")
        self.assertNotIn("private-input", response.text)


class ErrorRecordTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AgentPostgresTests.asyncSetUp
    asyncTearDown = fixtures.AgentPostgresTests.asyncTearDown
    snapshot = fixtures.AgentPostgresTests.snapshot
    http = fixtures.AgentPostgresTests.http

    async def test_failure_keeps_safe_code_and_can_be_explained_without_trace(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        await save_run_failure(self.sessions, run_id, version, ProcessingError(stage="run", error_type="HTTPStatusError",
            http_status=401, reason="Authorization: Bearer provider-private-token", key="model_setup"))
        async with self.sessions() as session:
            row = (await session.execute(select(processing_errors).where(processing_errors.c.run_id == run_id))).mappings().one()
            self.assertEqual(row["error_code"], ErrorCode.MODEL_AUTH)
            self.assertNotIn("reason", row)
        async with self.http() as client:
            response = await client.get(f"/api/runs/{run_id}/errors")
        self.assertEqual(response.status_code, 200, response.text)
        item = response.json()["items"][0]
        self.assertEqual(item["error"]["code"], ErrorCode.MODEL_AUTH)
        self.assertIn("凭据", item["error"]["title"])
        self.assertIn("API 密钥", item["error"]["suggestion"])
        self.assertNotIn("provider-private-token", response.text)

    async def test_error_code_migration_preserves_existing_error_records(self):
        path = Path(__file__).resolve().parents[2] / "migrations/versions/20261220_39_public_error_codes.py"
        spec = importlib.util.spec_from_file_location("public_error_migration", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        async with self.engine.begin() as connection:
            await connection.execute(text("ALTER TABLE processing_errors DROP COLUMN error_code"))
            run_id = (await connection.execute(select(processing_runs.c.id).limit(1))).scalar_one()
            old_id = uuid4()
            await connection.execute(processing_errors.insert().values(id=old_id, run_id=run_id,
                occurred_at=now(), stage="fetch", attempts=1, error_count=1, trace_id="a" * 32))
            def migrate(sync):
                with Operations.context(MigrationContext.configure(sync)):
                    module.upgrade()
            await connection.run_sync(migrate)
            columns = (await connection.execute(text("SELECT column_name FROM information_schema.columns WHERE table_schema=:schema AND table_name='processing_errors'"), {"schema": self.schema})).scalars().all()
            self.assertIn("error_code", columns)
            row = (await connection.execute(select(processing_errors).where(processing_errors.c.id == old_id))).mappings().one()
            self.assertEqual(row["error_code"], ErrorCode.UNKNOWN)
            self.assertEqual(row["stage"], "fetch")
