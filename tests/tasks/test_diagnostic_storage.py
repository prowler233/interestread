"""诊断职责、持久补报、隔离查询和非破坏迁移的局部验收。"""
import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest
from uuid import uuid4, UUID
import httpx
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text, select
from src.telemetry import transport
from src.telemetry.tracing import trace_id
from src.db.tables import device_connection_events, processing_runs
from src.tasks.failures import business_record, retry_class
from tests.accounts.test_accounts import AccountDatabaseFixture

class QueueTests(unittest.TestCase):
    def test_durable_batch_survives_export_failure_and_replays_once(self):
        with TemporaryDirectory() as directory:
            queue = transport.TraceQueue(directory)
            uid = queue.put(transport.diagnostic_payload(trace_id(uuid4()), {"exception.type":"TimeoutError"}))
            exporter = transport.DurableSpanExporter()
            self.addCleanup(exporter.stopped.set)
            exporter.queue = queue
            with patch.object(transport, '_device', False), patch.object(transport, 'settings', return_value=type('Settings', (), {'enabled': True})()):
                with patch.object(transport, 'send', side_effect=transport.TraceUnavailable()):
                    self.assertFalse(exporter.force_flush())
                self.assertEqual(queue.pending()[0]['id'], str(uid))
                exporter.retry_at = 0
                with patch.object(transport, 'send') as send:
                    self.assertTrue(exporter.force_flush())
                    self.assertTrue(exporter.force_flush())
                    send.assert_called_once()
                self.assertEqual(queue.pending(), [])

    def test_partial_success_is_quarantined_without_automatic_retry(self):
        with TemporaryDirectory() as directory:
            queue = transport.TraceQueue(directory)
            uid = queue.put(transport.diagnostic_payload(trace_id(uuid4()), {"exception.type":"Failure"}))
            exporter = transport.DurableSpanExporter()
            self.addCleanup(exporter.stopped.set)
            exporter.queue = queue
            with patch.object(transport, '_device', False), patch.object(transport, 'settings', return_value=type('Settings', (), {'enabled': True})()), patch.object(transport, 'send', side_effect=transport.TraceRejected()) as send:
                exporter.force_flush()
                exporter.force_flush()
                send.assert_called_once()
            self.assertTrue((Path(directory)/'rejected'/f'{uid}.json').exists())

    def test_sdk_payload_preserves_trace_and_parent_ids_and_redacts_exception(self):
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
        provider = TracerProvider()
        self.addCleanup(provider.shutdown)
        memory = InMemorySpanExporter()
        provider.add_span_processor(SimpleSpanProcessor(memory))
        tracer = provider.get_tracer('test')
        with tracer.start_as_current_span('parent'):
            with tracer.start_as_current_span('child') as span:
                span.set_attribute('exception.message','token=secret')
                span.set_attribute('api_key','private')
        payload = transport.sdk_payload(memory.get_finished_spans())
        child,parent = list(transport.iter_spans(payload))
        self.assertEqual(child['traceId'],parent['traceId'])
        self.assertEqual(child['parentSpanId'],parent['spanId'])
        self.assertEqual(len(child['traceId']),32)
        self.assertEqual(len(child['spanId']),16)
        self.assertNotIn('private',json.dumps(payload))
        self.assertNotIn('token=secret',json.dumps(payload))

    def test_rejected_connection_event_is_preserved_locally(self):
        from src.devices.diagnostics import ConnectionJournal
        with TemporaryDirectory() as directory:
            journal=ConnectionJournal(Path(directory)/'device.json','http://test')
            journal.record('timeout',exc=TimeoutError('token=secret'))
            event=journal.pending()[0]
            journal.quarantine([event['id']])
            self.assertEqual(journal.pending(),[])
            rejected=json.loads(journal.path.with_name('rejected-'+journal.path.name).read_text())
            self.assertEqual(rejected[0]['id'],event['id'])
            self.assertIn('exception.stacktrace',rejected[0]['details'])
            self.assertNotIn('token=secret',json.dumps(rejected))

    def test_checkpoint_keeps_decisions_and_business_totals(self):
        value = business_record({'error_type':'OpenCliConnectionUnavailable', 'reason':'private', 'http_status':502,
                                 'attempts':2, 'duration_ms':30, 'failed':3, 'source_id':'wire'}, 'a'*32)
        self.assertEqual(value, dict(attempts=2, failed=3, source_id='wire', trace_id='a'*32, stop_source=True))
        self.assertEqual(retry_class('ContextOverflow','failed'), 'context_limit')
        self.assertEqual(retry_class('CompletionIssue','invalid'), 'completion_check')
        self.assertEqual(retry_class('Permanent:HTTPStatusError','failed',{'http_status':403}), 'access_denied')

class TraceDeviceTests(AccountDatabaseFixture):
    async def bind_device(self):
        await self.register('alice')
        auth = self.headers(await self.login('alice'))
        device = (await self.client.post('/api/me/devices', headers=auth, json={'name':'local'})).json()
        return auth, device

    async def test_outage_keeps_local_event_unacknowledged_and_polling_works(self):
        from src.devices.diagnostics import ConnectionJournal
        auth, device = await self.bind_device()
        with TemporaryDirectory() as directory:
            journal = ConnectionJournal(Path(directory)/'device.json', 'http://test')
            journal.record('timeout', exc=TimeoutError('token=hidden'))
            event = journal.pending()[0]
        with patch.object(transport, 'send', side_effect=transport.TraceUnavailable()):
            response = await self.client.post('/api/device/exchange', headers=self.headers(device['token']), json={'connection_events':[event]})
        self.assertEqual(response.status_code,200,response.text)
        self.assertEqual(response.json()['accepted_connection_events'],[])
        async with self.sessions() as session:
            self.assertEqual(list((await session.execute(select(device_connection_events))).all()),[])
        with patch.object(transport,'send') as send:
            response = await self.client.post('/api/device/exchange', headers=self.headers(device['token']), json={'connection_events':[event]})
        self.assertEqual(response.json()['accepted_connection_events'],[event['id']])
        payload = json.dumps(send.call_args.args[0])
        self.assertIn('exception.stacktrace',payload)
        self.assertNotIn('hidden',payload)
        async with self.sessions() as session:
            receipt = (await session.execute(select(device_connection_events))).mappings().one()
        self.assertNotIn('reason',receipt)
        self.assertNotIn('http_status',receipt)
        self.assertTrue(receipt['trace_id'])
        with patch('src.tasks.diagnostics.httpx.AsyncClient') as client:
            foreign = await self.client.get('/api/traces/'+receipt['trace_id'])
            self.assertIn(foreign.status_code,(401,404))
            client.assert_not_called()

    async def test_spooled_batch_is_owned_and_replayed_without_sql_details(self):
        auth, device = await self.bind_device()
        payload = transport.diagnostic_payload(trace_id(uuid4()), {'exception.type':'ValueError','exception.message':'redacted'})
        batch = dict(id=str(transport.batch_id(payload)),payload=payload)
        with patch.object(transport,'send'):
            response = await self.client.post('/api/device/exchange',headers=self.headers(device['token']),json={'trace_batches':[batch]})
        self.assertEqual(response.status_code,200,response.text)
        self.assertEqual(response.json()['accepted_trace_batches'],[batch['id']])
        async with self.sessions() as session:
            receipt = (await session.execute(select(device_connection_events))).mappings().one()
        self.assertNotEqual(receipt['trace_id'],next(transport.iter_spans(payload))['traceId'])
        real_client = httpx.AsyncClient
        def factory(**kwargs):
            return real_client(**kwargs,transport=httpx.MockTransport(lambda request:httpx.Response(200,json={'data':[{'spans':[{
                'spanID':'1'*16, 'operationName':'source.fetch', 'startTime':123, 'duration':4000,
                'tags':[{'key':'exception.type','value':'ValueError'}, {'key':'exception.message','value':'token=secret'},
                        {'key':'exception.stacktrace','value':'stack'}]}]}]})))
        with patch('src.tasks.diagnostics.httpx.AsyncClient',side_effect=factory):
            response = await self.client.get('/api/traces/'+receipt['trace_id'],headers=auth)
        self.assertEqual(response.status_code,200,response.text)
        self.assertEqual(response.json()['items'][0]['duration_ms'],4)
        self.assertNotIn('token=secret',response.text)

    async def test_foreign_owner_cannot_query_or_upload_to_another_run(self):
        from sqlalchemy import insert
        from src.db.database import now
        from src.db.tables import users
        auth, device = await self.bind_device()
        await self.register('bob')
        bob_auth = self.headers(await self.login('bob'))
        async with self.sessions.begin() as session:
            bob = await session.scalar(select(users.c.id).where(users.c.username == 'bob'))
            run = uuid4()
            await session.execute(insert(processing_runs).values(id=run,owner_id=bob,status='success',
                execution_version=1,started_at=now(),lease_expires_at=now(),config_snapshot={},summary={}))
        payload=transport.diagnostic_payload(trace_id(run), {'exception.type':'Forbidden'})
        batch=dict(id=str(transport.batch_id(payload)),payload=payload)
        with patch.object(transport,'send') as send:
            response=await self.client.post('/api/device/exchange',headers=self.headers(device['token']),json={'trace_batches':[batch]})
            self.assertEqual(response.status_code,401)
            send.assert_not_called()
        with patch('src.tasks.diagnostics.httpx.AsyncClient') as client:
            response=await self.client.get('/api/traces/'+trace_id(run),headers=auth)
            self.assertEqual(response.status_code,404)
            client.assert_not_called()


class MigrationTests(AccountDatabaseFixture):
    async def test_export_failure_rolls_back_and_success_preserves_business_rows(self):
        file = Path(__file__).resolve().parents[2]/'migrations/versions/20261218_36_trace_diagnostics.py'
        spec=importlib.util.spec_from_file_location('diagnostic_migration_test',file)
        migration=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(migration)
        def apply(conn, operation):
            with Operations.context(MigrationContext.configure(conn)):
                operation()
        run=uuid4()
        async with self.engine.begin() as connection:
            await connection.run_sync(lambda conn:apply(conn,migration.downgrade))
            await connection.execute(text("INSERT INTO processing_runs(id,status,execution_version,lease_expires_at,started_at,config_snapshot,summary) VALUES(:id,'failed',1,now(),now(),'{}','{}')"), {'id':run})
            await connection.execute(text("INSERT INTO processing_errors(run_id,occurred_at,stage,error_type,reason) VALUES(:id,now(),'fetch','TimeoutError','legacy-detail')"), {'id':run})
        with patch.object(migration,'record',side_effect=transport.TraceUnavailable()):
            with self.assertRaises(transport.TraceUnavailable):
                async with self.engine.begin() as connection:
                    await connection.run_sync(lambda conn:apply(conn,migration.upgrade))
        async with self.engine.connect() as connection:
            self.assertEqual(await connection.scalar(text('SELECT reason FROM processing_errors')), 'legacy-detail')
        captured=[]
        def receive(details, **kwargs):
            self.assertTrue(kwargs['strict'])
            captured.append(details)
            return kwargs.get('tid') or trace_id(kwargs['run_id'])
        with patch.object(migration,'record',side_effect=receive):
            async with self.engine.begin() as connection:
                await connection.run_sync(lambda conn:apply(conn,migration.upgrade))
        self.assertEqual(captured[0]['exception.message'],'legacy-detail')
        async with self.engine.connect() as connection:
            row=(await connection.execute(text('SELECT * FROM processing_errors'))).mappings().one()
            self.assertEqual(row['error_count'],1)
            self.assertEqual(row['trace_id'],trace_id(run))
            self.assertNotIn('reason',row)
            self.assertNotIn('error_type',row)
