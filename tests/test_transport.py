import asyncio
import unittest
from collections.abc import Callable, Iterable
from unittest.mock import patch

from aiohttp import WSCloseCode, WSMsgType, WSServerHandshakeError, web
from aiohttp.test_utils import TestClient, TestServer

from plugin.activity import transport


PATH = '/plugins/hermes-agents-activity-for-discord/v1/ws'
ORIGIN = 'chrome-extension://' + 'a' * 32
TOKEN = 'test-only-read-token'
AUTH = {'v': 1, 'type': 'auth', 'token': TOKEN}


class TransportTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, rows: Callable = list, token: str | None = TOKEN,
                    origins: Iterable[str] | None = (ORIGIN,)):
        app = web.Application()
        transport.mount(app, rows, token, origins)
        client = TestClient(TestServer(app, host='127.0.0.1'))
        self.addAsyncCleanup(client.close)
        await client.start_server()
        return client

    async def test_only_exact_extension_origin(self):
        client = await self.start()
        for origin in (None, 'null', ORIGIN + '/', ORIGIN + '.example',
                       'chrome-extension://' + 'b' * 32, 'https://example.org'):
            with self.subTest(origin=origin), self.assertRaises(WSServerHandshakeError) as error:
                await client.ws_connect(PATH, origin=origin)
            self.assertEqual(error.exception.status, 403)
        with self.assertRaises(WSServerHandshakeError):
            await client.ws_connect(PATH, headers=[('Origin', ORIGIN), ('Origin', ORIGIN)])

    async def test_missing_or_unsafe_configuration(self):
        for token, origins, origin in ((None, [ORIGIN], ORIGIN), ('  ', [ORIGIN], ORIGIN),
                                       (TOKEN, None, ORIGIN), (TOKEN, ['*'], ORIGIN),
                                       (TOKEN, ['https://example.org'], 'https://example.org')):
            client = await self.start(token=token, origins=origins)
            with self.subTest(origins=origins), self.assertRaises(WSServerHandshakeError) as error:
                await client.ws_connect(PATH, origin=origin)
            self.assertIn(error.exception.status, (403, 503))

    async def test_first_message_must_authenticate_before_collection(self):
        calls = []
        client = await self.start(lambda: calls.append(1) or [])
        for message in ({**AUTH, 'token': 'wrong'}, {**AUTH, 'v': True}, [],
                        {'v': 1, 'type': 'ping'}, {**AUTH, 'token': 1}):
            ws = await client.ws_connect(PATH, origin=ORIGIN)
            await ws.send_json(message)
            reply = await ws.receive(timeout=1)
            self.assertEqual((reply.type, reply.data), (WSMsgType.CLOSE, WSCloseCode.POLICY_VIOLATION))
        self.assertFalse(calls)

    async def authenticate(self, client):
        ws = await client.ws_connect(PATH, origin=ORIGIN)
        await ws.send_json(AUTH)
        return ws

    async def test_complete_snapshots_on_change_and_reconnect(self):
        one = dict(guild_id='10', thread_id='11', main=True, workers=None,
                   processes=0, needs_input=False)
        two = dict(one, thread_id='12', main=None, needs_input=True)
        rows = [dict(one, detail='private'), two.copy()]
        client = await self.start(lambda: rows)
        ws = await self.authenticate(client)
        initial = await ws.receive_json(timeout=1)
        self.assertEqual(set(initial), {'v', 'type', 'epoch', 'seq', 'threads'})
        self.assertEqual((initial['v'], initial['type'], initial['threads']), (1, 'snapshot', [one, two]))
        self.assertIsInstance(initial['epoch'], str)
        self.assertIs(type(initial['seq']), int)
        self.assertGreaterEqual(initial['seq'], 0)
        rows.reverse()
        rows[1]['detail'] = 'changed but still private'
        with self.assertRaises(asyncio.TimeoutError):
            await ws.receive(timeout=1.2)
        rows[0]['workers'] = 2
        changed = await ws.receive_json(timeout=2)
        self.assertEqual(changed['threads'], [one, dict(two, workers=2)])
        self.assertEqual(changed['epoch'], initial['epoch'])
        self.assertGreater(changed['seq'], initial['seq'])
        await ws.close()
        del rows[1]
        ws = await self.authenticate(client)
        self.assertEqual((await ws.receive_json(timeout=1))['threads'], [dict(two, workers=2)])
        rows.clear()
        self.assertEqual((await ws.receive_json(timeout=2))['threads'], [])

    async def test_failed_collection_is_unavailable_not_empty(self):
        def broken():
            raise RuntimeError('private collector detail')

        for collector in (broken, lambda: [dict(guild_id='1')]):
            client = await self.start(collector)
            ws = await self.authenticate(client)
            reply = await ws.receive(timeout=1)
            self.assertEqual((reply.type, reply.data, reply.extra),
                             (WSMsgType.CLOSE, WSCloseCode.INTERNAL_ERROR, 'unavailable'))

    async def test_v1_heartbeat(self):
        client = await self.start()
        ws = await self.authenticate(client)
        await ws.receive_json(timeout=1)
        await ws.send_json({'v': 1, 'type': 'ping'})
        self.assertEqual(await ws.receive_json(timeout=1), {'v': 1, 'type': 'pong'})
        await ws.send_json({'v': 2, 'type': 'ping'})
        self.assertEqual((await ws.receive(timeout=1)).data, WSCloseCode.POLICY_VIOLATION)

    async def test_idle_auth_deadline_sends_no_snapshot(self):
        calls = []
        client = await self.start(lambda: calls.append(1) or [])
        with patch.object(transport, '_AUTH_TIMEOUT', 0.1):
            ws = await client.ws_connect(PATH, origin=ORIGIN,
                                         headers={'Authorization': f'Bearer {TOKEN}'})
            reply = await ws.receive(timeout=1)
            self.assertEqual((reply.type, reply.data), (WSMsgType.CLOSE, WSCloseCode.POLICY_VIOLATION))
        self.assertFalse(calls)

    async def test_server_heartbeat_requires_v1_pong(self):
        client = await self.start()
        with patch.object(transport, '_HEARTBEAT_INTERVAL', 0.15, create=True):
            ws = await self.authenticate(client)
            await ws.receive_json(timeout=1)
            ping = {'v': 1, 'type': 'ping'}
            self.assertEqual(await ws.receive_json(timeout=1), ping)
            await ws.send_json({'v': 1, 'type': 'pong'})
            self.assertEqual(await ws.receive_json(timeout=1), ping)
            reply = await ws.receive(timeout=1)
            self.assertEqual((reply.type, reply.data), (WSMsgType.CLOSE, WSCloseCode.GOING_AWAY))

    async def test_frame_size_limit(self):
        client = await self.start()
        ws = await client.ws_connect(PATH, origin=ORIGIN)
        await ws.send_str('x' * 8192)
        self.assertEqual((await ws.receive(timeout=1)).data, WSCloseCode.MESSAGE_TOO_BIG)

    async def test_slots_include_pending_auth_and_are_released(self):
        client = await self.start()
        with patch.object(transport, '_MAX_CONNECTIONS', 2, create=True):
            pending = await client.ws_connect(PATH, origin=ORIGIN)
            active = await self.authenticate(client)
            await active.receive_json(timeout=1)
            with self.assertRaises(WSServerHandshakeError) as error:
                await client.ws_connect(PATH, origin=ORIGIN)
            self.assertEqual(error.exception.status, 429)
            await pending.close()
            replacement = await self.authenticate(client)
            self.assertEqual((await replacement.receive_json(timeout=1))['threads'], [])

    async def test_shutdown_closes_authenticated_and_pending_clients(self):
        client = await self.start()
        active = await self.authenticate(client)
        await active.receive_json(timeout=1)
        pending = await client.ws_connect(PATH, origin=ORIGIN)
        _, *replies = await asyncio.wait_for(asyncio.gather(
            client.server.close(), active.receive(), pending.receive()), timeout=2)
        for reply in replies:
            self.assertEqual((reply.type, reply.data), (WSMsgType.CLOSE, WSCloseCode.GOING_AWAY))
