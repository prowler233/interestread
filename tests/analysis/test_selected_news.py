"""选择资料时保持账户隔离，并把引用和用户问题分开。"""
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, patch
from uuid import uuid4
from pydantic import ValidationError
from src.analysis.references import selected_news
from src.contracts.schemas import FollowupCreate, RunCreate
from src.news.library import NewsNotFound


class SelectionSchemaTests(TestCase):
    def test_direct_questions_remain_supported(self):
        self.assertEqual(RunCreate(task_type="agent", question="直接提问").selected_news_ids, [])
        self.assertEqual(FollowupCreate(question="继续", request_id=uuid4()).selected_news_ids, [])

    def test_limits_and_workflow_rejection(self):
        for schema, args in ((RunCreate, {"task_type": "agent"}), (FollowupCreate, {"request_id": uuid4()})):
            with self.assertRaises(ValidationError):
                schema(question="调查", selected_news_ids=[uuid4() for _ in range(6)], **args)
        with self.assertRaises(ValidationError):
            RunCreate(task_type="workflow", selected_news_ids=[uuid4()])


class SelectionAccessTests(IsolatedAsyncioTestCase):
    async def test_each_reference_is_checked_for_owner_and_deduplicated(self):
        owner, first, second = uuid4(), uuid4(), uuid4()
        lookup = AsyncMock(side_effect=[{"title": "事件一"}, {"title": "事件二"}])
        with patch("src.analysis.references.require_news_item", lookup):
            result = await selected_news(object(), [first, first, second], owner_id=owner)
        self.assertEqual([item["news_item_id"] for item in result], [str(first), str(second)])
        self.assertEqual([item["title"] for item in result], ["事件一", "事件二"])
        self.assertTrue(all(call.kwargs["owner_id"] == owner for call in lookup.await_args_list))

    async def test_missing_or_other_account_news_is_rejected(self):
        with patch("src.analysis.references.require_news_item", AsyncMock(side_effect=NewsNotFound())):
            with self.assertRaises(NewsNotFound):
                await selected_news(object(), [uuid4()], owner_id=uuid4())
