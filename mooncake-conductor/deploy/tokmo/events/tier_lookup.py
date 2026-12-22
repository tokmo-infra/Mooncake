"""Select one Store per prefill worker. Retry only a read against the same Master."""

from collections import Counter
import asyncio

import aiohttp
import msgpack


class StoreView:
    def __init__(self, config, timeout, stats):
        self.index = (
            "http://127.0.0.1:" + str(config["index"]) if config.get("index") else None
        )
        self.admin = config["admin"] + "/batch_query_keys?keys="
        self.size = config.get("batch", 128)
        self.mode = config["mode"]
        self.timeout = timeout
        self.stats = stats
        self.counts = Counter()
        self.shadow = asyncio.Semaphore(2)

    async def read(self, client, keys, tier, validate):
        result = []
        for start in range(0, len(keys), self.size):
            batch = keys[start : start + self.size]
            async with client.get(
                self.admin + ",".join(batch),
                allow_redirects=False,
                timeout=self.timeout.get(),
            ) as resp:
                validate(resp.status == 200)
                payload = await resp.json(content_type=None)
            validate(payload["success"] is True and set(payload["data"]) == set(batch))
            self.stats["master_keys"] += len(batch)
            self.counts["master_keys"] += len(batch)
            result.extend(tier(payload["data"][k]) for k in batch)
        return bytes(result)

    async def probe(self, client, keys, tier, validate):
        if not keys:
            return
        indexed = None
        if self.mode in ("events", "shadow"):
            try:
                async with client.post(
                    self.index + "/tiers",
                    data=msgpack.packb(keys),
                    allow_redirects=False,
                    timeout=min(0.10, self.timeout.get()),
                ) as resp:
                    validate(resp.status == 200)
                    indexed = await resp.read()
                    validate(len(indexed) == len(keys) and max(indexed) <= 2)
            except (ValueError, aiohttp.ClientError, asyncio.TimeoutError):
                self.counts["index_fallback"] += 1
                indexed = None
        if indexed is not None and self.mode == "events":
            self.counts["event_keys"] += len(keys)
            for v in indexed:
                yield v
            return
        for start in range(0, len(keys), self.size):
            part = keys[start : start + self.size]
            values = await self.read(client, part, tier, validate)
            if indexed is not None:
                section = indexed[start : start + len(part)]
                self.counts["compared"] += len(part)
                self.counts["different"] += sum(i != v for i, v in zip(section, values))
            for v in values:
                yield v
