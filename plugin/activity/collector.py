"""Reduce profile-local Hermes observations to a sparse, content-free snapshot."""

from contextvars import copy_context
from time import monotonic
from dataclasses import dataclass, field
from threading import RLock, Thread


def snowflake(value):
    return (isinstance(value, str) and value.isascii() and value.isdecimal()
            and not value.startswith("0") and len(value) <= 20 and int(value) < 2**64)


@dataclass
class Owner:
    key: str
    root: str
    parent: str = ""
    turn: str = ""
    waiting: set[str] = field(default_factory=set)


class ActivitySampler:
    """One demand-driven read at a time; the aiohttp publisher never waits for tool I/O."""
    def __init__(self, read):
        self.read = read
        self.lock = RLock()
        self.values = {}
        self.sampled = float('-inf')
        self.busy = self.closed = False

    def counts(self, keys):
        with self.lock:
            age = monotonic() - self.sampled
            if keys and not self.closed and not self.busy and age >= 1:
                self.busy = True
                Thread(target=copy_context().run, args=(self._sample, tuple(keys)),
                       name='discord-activity-sample', daemon=True).start()
            return dict(self.values) if age < 5 and not self.closed else {}

    def _sample(self, keys):
        values = {}
        try:
            for key in keys:
                with self.lock:
                    if self.closed:
                        return
                try:
                    values[key] = self.read(key)
                except Exception:
                    # Includes unavailable tools/older schemas. Never log a tool payload.
                    values[key] = None
        finally:
            with self.lock:
                if not self.closed:
                    self.values, self.sampled = values, monotonic()
                self.busy = False

    def close(self):
        with self.lock:
            self.closed = True
            self.values.clear()


class Collector:
    def __init__(self, snapshot, *, authoritative=False, main=True, inputs=True):
        self.snapshot = snapshot
        self.authoritative = authoritative
        self.main, self.inputs = main, inputs
        self.lock = RLock()
        self.closed = False
        self.route_waits = {}  # only for requests without a session id
        self.routes = {}  # opaque session key -> real (guild, thread)
        self.owners = {}  # session id (including children) -> Owner

    def route(self, key, guild, thread):
        if key and snowflake(guild) and snowflake(thread):
            with self.lock:
                if not self.closed:
                    self.routes[key] = (guild, thread)

    def start(self, sid, turn, key, guild, thread):
        if not (sid and turn and key and snowflake(guild) and snowflake(thread)):
            return
        with self.lock:
            if self.closed:
                return
            self.route(key, guild, thread)
            self.owners[sid] = Owner(key, sid, turn=turn)

    def end(self, session_id, turn_id, **_):
        with self.lock:
            owner = self.owners.get(session_id)
            if owner and owner.turn == turn_id:
                owner.turn = ""
                owner.waiting.clear()

    def child_start(self, parent_session_id, child_session_id, **_):
        with self.lock:
            parent = self.owners.get(parent_session_id)
            if parent and child_session_id and child_session_id not in self.owners:
                self.owners[child_session_id] = Owner(parent.key, parent.root, parent_session_id)

    def child_stop(self, parent_session_id, child_session_id, **_):
        with self.lock:
            owner = self.owners.get(child_session_id)
            if owner and owner.parent and owner.parent == parent_session_id:
                del self.owners[child_session_id]

    def request(self, session_id, request_id, session_key="", **_):
        with self.lock:
            owner = self.owners.get(session_id)
            if owner and request_id and (not session_key or owner.key == session_key):
                owner.waiting.add(request_id)
            elif not session_id and request_id and session_key in self.routes:
                self.route_waits.setdefault(session_key, set()).add(request_id)

    def resolved(self, session_id, request_id, session_key="", **_):
        with self.lock:
            owner = self.owners.get(session_id)
            if owner:
                owner.waiting.discard(request_id)
            if pending := self.route_waits.get(session_key):
                pending.discard(request_id)
                if not pending:
                    self.route_waits.pop(session_key)

    def compacted(self, session_id, old_session_id='', **_):
        with self.lock:
            if not session_id or session_id in self.owners or old_session_id not in self.owners:
                return
            self.owners[session_id] = self.owners.pop(old_session_id)
            for owner in self.owners.values():
                if owner.root == old_session_id:
                    owner.root = session_id
                if owner.parent == old_session_id:
                    owner.parent = session_id

    def finalize(self, session_id, **_):
        with self.lock:
            owner = self.owners.pop(session_id, None)
            if not owner:
                return
            if owner.root == session_id:
                self.owners = {sid: o for sid, o in self.owners.items() if o.root != session_id}
            if not any(o.key == owner.key for o in self.owners.values()):
                self.routes.pop(owner.key, None)
                self.route_waits.pop(owner.key, None)

    def interrupt(self, session_key, **_):
        with self.lock:
            for owner in self.owners.values():
                if owner.key == session_key and not owner.parent:
                    owner.turn = ""
                    owner.waiting.clear()

    def close(self):
        with self.lock:
            self.closed = True
            self.owners.clear()
            self.routes.clear()
            self.route_waits.clear()

    def get_rows(self):
        with self.lock:
            counts = self.snapshot(set(self.routes))
            pending = {key for key, waits in self.route_waits.items() if waits}
            turns, children = set(), set()
            for owner in self.owners.values():
                if owner.waiting:
                    pending.add(owner.key)
                if owner.parent:
                    children.add(owner.key)
                elif owner.turn:
                    turns.add(owner.key)

            groups = {}
            observed_children = set()
            for key, dest in self.routes.items():
                sample = counts.get(key)
                if self.authoritative:
                    # A refused/unknown route grants no read, even of locally observed hooks.
                    if not isinstance(sample, dict):
                        continue
                    main_count = sample.get('main')
                    main = bool(main_count) if type(main_count) is int and main_count in (0, 1) else None
                    workers, processes = sample.get('workers'), sample.get('processes')
                else:
                    main = (key in turns) if self.main else None
                    workers, processes = None, sample
                    if key in children:
                        observed_children.add(dest)
                row = groups.setdefault(dest, dict(guild_id=dest[0], thread_id=dest[1],
                    main=False, workers=0, processes=0, needs_input=False))
                # Any known running main suffices; an idle claim needs every contributing key.
                if main is True or (row['main'] is not True and main is None):
                    row['main'] = main
                for field, value in (('workers', workers), ('processes', processes)):
                    if type(value) is not int or value < 0 or row[field] is None:
                        row[field] = None
                    else:
                        row[field] += value
                row['needs_input'] = (row['needs_input'] or key in pending) if self.inputs else None

            return [row for dest, row in sorted(groups.items()) if dest in observed_children
                    or (self.authoritative and row['workers'] != 0)
                    or any(row[k] != 0 for k in ('main', 'processes', 'needs_input'))]
