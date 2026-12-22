"""测试钩子的执行顺序、数据隔离、策略决定和控制信号传递。"""
import asyncio
import unittest
from uuid import uuid4

from pydantic import ValidationError

from src.analysis.agent.hooks import HookBlocked, HookContext, HookDecision, HookEvent, HookFailed, HookRegistry


class HookTests(unittest.IsolatedAsyncioTestCase):
    def event(self, name="before_tool"):
        return HookEvent(name=name, context=HookContext(run_id=uuid4(), analysis_session_id=uuid4(),
                         execution_version=1, tool_call_id=uuid4()), data={"arguments": {"query": "Nova"}})

    async def test_order_private_copies_and_immutable_identity(self):
        hooks, seen = HookRegistry(), []
        event = self.event()

        @hooks.on("before_tool")
        async def first(received):
            seen.append("first")
            received.data["arguments"]["query"] = "mutated"
            with self.assertRaises(ValidationError) as frozen:
                received.context.execution_version = 99
            self.assertEqual(frozen.exception.errors()[0]["type"], "frozen_instance")

        @hooks.on("before_tool")
        async def second(received):
            seen.append(received.data["arguments"]["query"])

        self.assertEqual(await hooks.emit(event), [])
        self.assertEqual(seen, ["first", "Nova"])
        self.assertEqual(event.data["arguments"]["query"], "Nova")

    async def test_observer_failure_does_not_skip_later_handlers(self):
        hooks, seen = HookRegistry(), []

        @hooks.on("after_tool")
        async def broken(event):
            raise RuntimeError("private-exception-message")

        @hooks.on("after_tool")
        async def later(event):
            seen.append(event.name)

        issues = await hooks.emit(self.event("after_tool"))
        self.assertEqual(seen, ["after_tool"])
        self.assertEqual(issues[0].error_type, "RuntimeError")
        self.assertNotIn("private-exception-message", repr(issues))

    async def test_policy_can_deny_and_policy_errors_fail_closed(self):
        hooks, seen = HookRegistry(), []

        @hooks.on("before_tool")
        async def deny(event):
            return HookDecision(allowed=False, reason="disabled by policy")

        @hooks.on("before_tool")
        async def later(event):
            seen.append("should not execute")

        with self.assertRaises(HookBlocked) as blocked:
            await hooks.emit(self.event())
        self.assertEqual(blocked.exception.issue.reason, "disabled by policy")
        self.assertEqual(seen, [])

        broken = HookRegistry()
        @broken.on("before_model")
        async def invalid_decision(event):
            return False
        with self.assertRaises(HookFailed):
            await broken.emit(self.event("before_model"))

    async def test_timeout_isolated_for_observers_and_blocking_for_policies(self):
        hooks = HookRegistry(timeout=0.01)
        async def slow(event):
            await asyncio.Event().wait()
        hooks.on("after_tool", slow)
        hooks.on("before_tool", slow)
        self.assertEqual((await hooks.emit(self.event("after_tool")))[0].error_type, "TimeoutError")
        with self.assertRaises(HookFailed) as failed:
            await hooks.emit(self.event())
        self.assertEqual(failed.exception.issue.error_type, "TimeoutError")

    async def test_cancellation_and_execution_loss_are_never_swallowed(self):
        hooks = HookRegistry()
        @hooks.on("after_model")
        async def cancelled(event):
            raise asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await hooks.emit(self.event("after_model"))

        class OwnerLost(RuntimeError):
            pass
        lost = False
        guard = HookRegistry()
        @guard.on("before_tool")
        async def revoke(event):
            nonlocal lost
            lost = True
        async def check():
            if lost:
                raise OwnerLost()
        with self.assertRaises(OwnerLost):
            await guard.emit(self.event(), check_active=check)

        propagated = HookRegistry()
        @propagated.on("after_tool")
        async def control_signal(event):
            raise OwnerLost()
        with self.assertRaises(OwnerLost):
            await propagated.emit(self.event("after_tool"), propagate=(OwnerLost,))

    async def test_event_ids_are_stable_for_the_same_tool_phase(self):
        event = self.event("after_tool")
        resumed = event.model_copy(update={"context": event.context.model_copy(update={"execution_version": 2})})
        self.assertEqual(event.event_id, resumed.event_id)
        retry = event.model_copy(update={"context": event.context.model_copy(update={"attempt": 1})})
        self.assertNotEqual(event.event_id, retry.event_id)
        with self.assertRaises(ValueError):
            HookRegistry().on("unknown")

    async def test_policy_revalidates_decisions_even_when_model_copy_bypasses_validation(self):
        with self.assertRaises(ValidationError):
            HookDecision(allowed="false")
        with self.assertRaises(ValidationError):
            HookDecision(reason="x" * 1001)
        hooks, seen = HookRegistry(), []
        @hooks.on("before_tool")
        async def malformed(event):
            return HookDecision().model_copy(update={"allowed": "false"})
        @hooks.on("before_tool")
        async def later(event):
            seen.append(True)
        with self.assertRaises(HookFailed) as failed:
            await hooks.emit(self.event())
        self.assertEqual(failed.exception.issue.error_type, "ValidationError")
        self.assertEqual(seen, [])

    async def test_event_json_roundtrip_preserves_ids_and_rejects_unknown_fields(self):
        event = self.event()
        restored = HookEvent.model_validate_json(event.model_dump_json())
        self.assertEqual(restored.event_id, event.event_id)
        self.assertEqual(restored.context.run_id, event.context.run_id)
        with self.assertRaises(ValidationError):
            HookEvent.model_validate({**event.model_dump(), "unexpected": True})


if __name__ == "__main__":
    unittest.main()
