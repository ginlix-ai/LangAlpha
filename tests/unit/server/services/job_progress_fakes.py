"""An in-memory Redis with the commands live progress uses, its scripts run
as Redis would run them, and a cache client around it whose locks are keys
of that Redis, as the real client's are."""

from __future__ import annotations

import json
from typing import Any

from src.server.services import job_progress
from src.server.services.job_progress import registry, snapshot


def _b(value: Any) -> bytes:
    return value if isinstance(value, bytes) else str(value).encode()


class Redis:
    def __init__(self) -> None:
        self.strings: dict[str, bytes] = {}
        self.hashes: dict[str, dict[bytes, bytes]] = {}
        self.sets: dict[str, set[bytes]] = {}
        self.ttl: dict[str, float] = {}
        #: Every message published, as ``(channel, event)``.
        self.published: list[tuple[str, dict]] = []
        #: Every record a snapshot write kept, as ``(key, record)``.
        self.kept: list[tuple[str, dict]] = []
        #: Every round trip: a command, or a pipeline's commands.
        self.round_trips: list[list[str]] = []
        self.fail = False

    def _check(self) -> None:
        if self.fail:
            raise ConnectionError("redis down")

    def events(self, command_id: str | None = None) -> list[dict]:
        """The progress events published, for one job or every job."""
        return [
            e
            for _, e in self.published
            if e.get("type") == "command_progress"
            and (command_id is None or e["command_id"] == command_id)
        ]

    # -- commands -----------------------------------------------------------

    async def get(self, key):
        self._check()
        return self.strings.get(key)

    async def set(self, key, value, *, nx=False, ex=None, px=None):
        self._check()
        return self._set(key, value, nx=nx, ex=ex if ex is not None else px)

    async def mget(self, keys):
        self._check()
        return [self.strings.get(k) for k in keys]

    async def hgetall(self, key):
        self._check()
        return dict(self.hashes.get(key, {}))

    async def smembers(self, key):
        self._check()
        return set(self.sets.get(key, set()))

    async def publish(self, channel, body):
        self._check()
        self.published.append((channel, json.loads(body)))
        return 1

    async def eval(self, script, numkeys, *args):
        self._check()
        self.round_trips.append(["eval"])
        return self._eval(script, numkeys, *args)

    def pipeline(self, *, transaction=True):
        return _Pipe(self)

    # -- what both run --------------------------------------------------------

    def _set(self, key, value, *, nx=False, ex=None):
        if nx and key in self.strings:
            return None
        self.strings[key] = _b(value)
        if ex is not None:
            self.ttl[key] = ex
        return True

    def _delete(self, *keys):
        for key in keys:
            for store in (self.strings, self.hashes, self.sets):
                store.pop(key, None)

    def _eval(self, script, numkeys, *args):
        keys, argv = list(args[:numkeys]), list(args[numkeys:])
        if script is registry._DROP_IF_EMPTY_LUA:
            if self.hashes.get(keys[0]):
                return 0
            self.sets.get(keys[1], set()).discard(_b(argv[0]))
            return 1
        if script is registry._FOLLOW_LUA:
            ended, jobs, job, computers, *thread = keys
            command_id, body, ttl, computer_id = argv
            if ended in self.strings:
                return 0
            self.hashes.setdefault(jobs, {})[_b(command_id)] = _b(body)
            self.ttl[jobs] = ttl
            self._set(job, body, ex=ttl)
            self.sets.setdefault(computers, set()).add(_b(computer_id))
            self.ttl[computers] = ttl
            if thread:
                self.sets.setdefault(thread[0], set()).add(_b(command_id))
                self.ttl[thread[0]] = ttl
            return 1
        if script is job_progress._END_LUA:
            ended, snap, job, jobs, *thread = keys
            command_id, ttl, claim = argv
            shown = 1 if self.hashes.get(snap) else 0
            self._delete(snap, job)
            self.hashes.get(jobs, {}).pop(_b(command_id), None)
            if not self.hashes.get(jobs):
                self.hashes.pop(jobs, None)
            if thread:
                self.sets.get(thread[0], set()).discard(_b(command_id))
            mine = f"{claim}:".encode()
            if self._set(ended, mine + str(shown).encode(), nx=True, ex=ttl):
                return [1, shown]
            held = self.strings.get(ended, b"")
            if held.startswith(mine):
                return [1, int(held[len(mine) :])]
            return [0, shown]
        if script is job_progress._TELL_LUA:
            (told,) = keys
            channel, body, ttl = argv
            if not self._set(told, "1", nx=True, ex=ttl):
                return 0
            self.published.append((channel, json.loads(body)))
            return 1
        if script is snapshot._WRITE_LUA:
            snap, ended, lease = keys
            token, ttl, channel, body, gone, *rest = argv
            if ended in self.strings or self.strings.get(lease) != _b(token):
                return 0
            gone = int(gone)
            dropped, pairs = rest[:gone], rest[gone:]
            for field in dropped:
                self.hashes.get(snap, {}).pop(_b(field), None)
            if pairs:
                held = self.hashes.setdefault(snap, {})
                for field, value in zip(pairs[::2], pairs[1::2]):
                    held[_b(field)] = _b(value)
                    self.kept.append((snap, json.loads(value)))
                self.ttl[snap] = ttl
            if channel:
                self.published.append((channel, json.loads(body)))
            return 1
        raise NotImplementedError(script)

    def _apply(self, op: str, key: str, *rest: Any, **kw: Any) -> Any:
        if op == "eval":
            return self._eval(key, *rest)
        if op == "get":
            return self.strings.get(key)
        if op == "hset":
            self.hashes.setdefault(key, {})[_b(rest[0])] = _b(rest[1])
        elif op == "hgetall":
            return dict(self.hashes.get(key, {}))
        elif op == "set":
            return self._set(key, rest[0], ex=kw.get("ex"))
        elif op == "sadd":
            self.sets.setdefault(key, set()).add(_b(rest[0]))
        elif op == "expire":
            self.ttl[key] = rest[0]
        else:
            raise NotImplementedError(op)
        return True


class _Pipe:
    def __init__(self, redis: Redis) -> None:
        self.redis, self.queued = redis, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def __getattr__(self, op):
        def queue(key, *args, **kw):
            self.queued.append((op, key, args, kw))

        return queue

    async def execute(self, raise_on_error=True):
        self.redis._check()
        self.redis.round_trips.append([op for op, *_ in self.queued])
        out = []
        for op, key, args, kw in self.queued:
            try:
                out.append(self.redis._apply(op, key, *args, **kw))
            except Exception as e:
                if raise_on_error:
                    raise
                out.append(e)
        return out


class Cache:
    """The cache client: the Redis, and the locks the leases are, kept in it
    as the real client keeps them."""

    def __init__(self, redis: Redis | None = None) -> None:
        self.client = redis or Redis()
        self.enabled = True

    async def acquire_lock(self, key, token, ttl_ms):
        return bool(self.client._set(key, token, nx=True, ex=ttl_ms))

    async def extend_lock(self, key, token, ttl_ms):
        return self.client.strings.get(key) == _b(token)

    async def release_lock(self, key, token):
        if self.client.strings.get(key) == _b(token):
            del self.client.strings[key]

    def holder(self, key) -> str | None:
        value = self.client.strings.get(key)
        return value.decode() if value is not None else None
