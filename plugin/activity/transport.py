"""Read-only, version 1 activity WebSocket transport."""

import asyncio
import hmac
import itertools
import json
import re
import uuid

from aiohttp import WSCloseCode, WSMsgType, web


_PATH = '/plugins/hermes-agents-activity-for-discord/v1/ws'
_ORIGIN = re.compile(r'chrome-extension://[a-p]{32}')
_AUTH_TIMEOUT = 5.0
_IO_TIMEOUT = 2.0
_MAX_MESSAGE = 4096
_POLL_INTERVAL = 1.0
_HEARTBEAT_INTERVAL = 20.0
_MAX_THREADS = 512
_MAX_CONNECTIONS = 8
_ID = re.compile(r'[0-9]{1,20}')
_FIELDS = ('guild_id', 'thread_id', 'main', 'workers', 'processes', 'needs_input')


def _public_rows(rows):
    # Bound the whole frame, not just each row. Never truncate a complete snapshot.
    if not isinstance(rows, list) or len(rows) > _MAX_THREADS:
        raise ValueError('invalid thread list')
    by_id = {}
    for row in rows:
        public = {key: row[key] for key in _FIELDS}
        ids = (public['guild_id'], public['thread_id'])
        if not all(isinstance(x, str) and _ID.fullmatch(x) for x in ids) or ids in by_id:
            raise ValueError('invalid thread identity')
        for key in ('main', 'needs_input'):
            if public[key] is not None and type(public[key]) is not bool:
                raise ValueError('invalid flag')
        for key in ('workers', 'processes'):
            n = public[key]
            if n is not None and not (type(n) is int and 0 <= n < 2**53):
                raise ValueError('invalid count')
        by_id[ids] = public
    return [by_id[key] for key in sorted(by_id)]


def _message(frame):
    if frame.type == WSMsgType.TEXT:
        try:
            data = json.loads(frame.data)
        except (ValueError, RecursionError):
            return None
        if isinstance(data, dict) and type(data.get('v')) is int and data['v'] == 1:
            return data
    return None


def _authenticated(data, secret):
    if not data or data.keys() != {'v', 'type', 'token'} or data['type'] != 'auth':
        return False
    try:
        return isinstance(data['token'], str) and hmac.compare_digest(data['token'].encode(), secret)
    except UnicodeEncodeError:
        return False


async def _stream(ws, get_rows, epoch, sequence):
    previous = None
    clock = asyncio.get_running_loop().time
    next_poll = clock()
    next_ping = next_poll + _HEARTBEAT_INTERVAL
    awaiting_pong = False
    while not ws.closed:
        if clock() >= next_poll:
            try:
                rows = _public_rows(get_rows())
            except Exception:
                await ws.close(code=WSCloseCode.INTERNAL_ERROR, message=b'unavailable')
                return
            if rows != previous:
                snapshot = dict(v=1, type='snapshot', epoch=epoch, seq=next(sequence), threads=rows)
                await asyncio.wait_for(ws.send_json(snapshot), _IO_TIMEOUT)
                previous = rows
            next_poll = clock() + _POLL_INTERVAL
        if clock() >= next_ping:
            if awaiting_pong:
                await ws.close(code=WSCloseCode.GOING_AWAY)
                return
            await asyncio.wait_for(ws.send_json({'v': 1, 'type': 'ping'}), _IO_TIMEOUT)
            awaiting_pong = True
            next_ping = clock() + _HEARTBEAT_INTERVAL
        try:
            delay = max(0, min(next_poll, next_ping) - clock())
            frame = await asyncio.wait_for(ws.receive(), delay)
        except asyncio.TimeoutError:
            continue
        if frame.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED, WSMsgType.ERROR):
            return
        message = _message(frame)
        if message == {'v': 1, 'type': 'ping'}:
            await asyncio.wait_for(ws.send_json({'v': 1, 'type': 'pong'}), _IO_TIMEOUT)
        elif message == {'v': 1, 'type': 'pong'}:
            awaiting_pong = False
        else:
            await ws.close(code=WSCloseCode.POLICY_VIOLATION)
            return


def mount(app, get_rows, token, allowed_origins):
    """Mount before startup with a dedicated read-only token and exact origins.

    get_rows runs on the app loop and must return a complete in-memory list
    without blocking. Unknown counts and flags are represented by None.
    """
    origins = {o for o in (allowed_origins or ()) if isinstance(o, str) and _ORIGIN.fullmatch(o)}
    secret = token.encode() if isinstance(token, str) and token.strip() else None
    epoch = uuid.uuid4().hex
    sequence = itertools.count()
    sockets = set()
    stopping = False

    async def shutdown(_app):
        nonlocal stopping
        stopping = True
        await asyncio.gather(*(ws.close(code=WSCloseCode.GOING_AWAY, drain=False)
                               for ws in sockets if ws.prepared))

    async def handle(request):
        if stopping or not origins or not secret or not callable(get_rows):
            raise web.HTTPServiceUnavailable()
        supplied = request.headers.getall('Origin', [])
        if len(supplied) != 1 or supplied[0] not in origins:
            raise web.HTTPForbidden()
        if len(sockets) >= _MAX_CONNECTIONS:
            raise web.HTTPTooManyRequests()
        ws = web.WebSocketResponse(max_msg_size=_MAX_MESSAGE, timeout=_IO_TIMEOUT, compress=False)
        sockets.add(ws)  # Reserve capacity before the handshake's first await.
        try:
            await ws.prepare(request)
            if stopping:
                await ws.close(code=WSCloseCode.GOING_AWAY)
                return ws
            try:
                frame = await asyncio.wait_for(ws.receive(), _AUTH_TIMEOUT)
                valid = _authenticated(_message(frame), secret)
            except asyncio.TimeoutError:
                valid = False
            if not valid:
                await ws.close(code=WSCloseCode.POLICY_VIOLATION)
            else:
                try:
                    await _stream(ws, get_rows, epoch, sequence)
                except (ConnectionError, asyncio.TimeoutError):
                    await ws.close(drain=False)
            return ws
        finally:
            sockets.discard(ws)

    app.router.add_get(_PATH, handle, allow_head=False)
    app.on_shutdown.append(shutdown)
