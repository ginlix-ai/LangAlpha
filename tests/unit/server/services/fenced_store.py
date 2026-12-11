"""The bar series cache's fenced writes over a test cache's ``store`` dict,
as ``RedisCacheClient`` makes them: counters read as 0 when absent, items
written only while each reads as expected, the counters moved in the same
write."""


class FencedStore:
    """Mixin for a test cache holding its values in ``self.store`` and
    writing them through ``self.set``.

    ``before_write``, when set, runs once just before the next fenced write
    is checked: another worker's write landing at that boundary."""

    before_write = None

    async def mget(self, keys):
        return [self.store.get(k) for k in keys]

    async def _race(self):
        hook, self.before_write = self.before_write, None
        if hook is not None:
            await hook()

    def _expire_in(self, key, ttl):
        ttls = getattr(self, "ttls", None)
        if ttls is not None and key in self.store:
            ttls[key] = ttl

    async def write_at_counters(self, items, *, counters, ttl, renew=()):
        await self._race()
        if any(int(self.store.get(key) or 0) != expected for key, expected, _ in counters):
            return False
        for key, expected, move in counters:
            if move:
                self.store[key] = expected + int(move)
        for renewed in (*(key for key, _, _ in counters), *renew):
            self._expire_in(renewed, ttl)
        for item_key, value, item_ttl in items:
            await self.set(item_key, value, item_ttl)
        return True
