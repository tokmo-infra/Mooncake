"""Loopback-only Store tier index. Requires a fresh publisher and contiguous event sequence."""

import asyncio
from collections import Counter
import json
import sys
import time
from pathlib import Path

import aiohttp
from aiohttp import web
import msgpack
import zmq
import zmq.asyncio


def require(test, reason):
    if not test:
        raise ValueError(reason)


class Index:
    def __init__(self, cfg):
        self.cfg = cfg
        self.prefix = cfg["prefix"] + "@group:"
        self.levels = {}
        self.stats = Counter()
        self.seq = self.published = self.checked = self.lag_since = 0
        self.fault = None
        self.connected = False
        self.verified = False

    def parse(self, key):
        if not key.startswith(self.prefix):
            return None
        group, sep, h = key[len(self.prefix) :].partition("@")
        if group not in self.cfg["groups"]:
            return None
        require(sep and len(h) == 64 and h.isalnum() and h == h.lower(), "bad_hash")
        return bytes.fromhex(group.zfill(2) + h)

    def apply(self, topic, seq, body):
        require(not topic and len(seq) == 8, "frames")
        n = int.from_bytes(seq, "big")
        require(n == self.seq + 1, "sequence_gap")
        _, events, dp = msgpack.unpackb(body)
        require(dp == 0 and events, "envelope")
        vendor = self.cfg.get("vendor", False)
        for e in events:
            require(
                e["backend_id"] == self.cfg["backend"] and e["tenant_id"] == "default",
                "domain",
            )
            for k, v in (
                ("block_size", self.cfg["block"]),
                ("dp_rank", 0),
                ("model_name", self.cfg["model"]),
            ):
                require(e[k] == v or (vendor and e[k] is None), "profile")
            op = e["event_type"]
            if op == "cleared":
                self.levels.clear()
                self.stats["cleared"] += 1
                continue
            require(op in ("stored", "removed"), "operation")
            key = self.parse(e["object_key"])
            if key is None:
                self.stats["other"] += 1
                continue
            medium = e["medium"]
            bit = {"cpu": 2, "disk": 1}[medium]
            old = self.levels.get(key, 0)
            updated = old | bit if op == "stored" else old & ~bit
            if updated:
                self.levels[key] = updated
            else:
                self.levels.pop(key, None)
            self.stats[op + "_" + medium] += 1
        self.stats["received"] += len(events)
        self.seq = n
        require(len(self.levels) <= self.cfg["max_entries"], "capacity")

    def healthy(self):
        return bool(
            self.verified
            and self.connected
            and not self.fault
            and time.monotonic() - self.checked < 1.5
            and self.published - self.seq <= 32
            and (not self.lag_since or time.monotonic() - self.lag_since < 0.45)
        )

    async def query(self, req):
        raw = await req.read()
        if not self.healthy():
            raise web.HTTPServiceUnavailable()
        try:
            keys = msgpack.unpackb(raw)
            require(type(keys) is list and 0 < len(keys) <= 8192, "batch")
            decoded = [self.parse(k) for k in keys]
            require(None not in decoded, "layout")
            response = bytes(min(2, self.levels.get(k, 0)) for k in decoded)
        except (KeyError, ValueError, TypeError, AttributeError):
            raise web.HTTPBadRequest() from None
        self.stats["queries"] += 1
        self.stats["keys"] += len(keys)
        return web.Response(body=response)

    async def status(self, req):
        return web.json_response(
            dict(
                self.stats,
                ready=self.healthy(),
                fault=self.fault,
                connected=self.connected,
                seq=self.seq,
                published=self.published,
                entries=len(self.levels),
            )
        )

    async def watch(self, client):
        while True:
            try:
                async with client.get(
                    self.cfg["admin"] + "/kv_events/status", allow_redirects=False
                ) as r:
                    require(r.status == 200, "status")
                    state = await r.json(content_type=None)
            except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError):
                self.checked = 0
                await asyncio.sleep(0.3)
                continue
            if not self.verified and not state["enabled"] and self.seq == 0:
                await asyncio.sleep(0.25)
                continue
            require(
                state["enabled"]
                and not state["dropped_events"]
                and not state.get("skipped_keyless_events", 0),
                "master_loss",
            )
            published = state["published_batches"]
            require(published >= self.published, "master_restart")
            self.published = published
            self.checked = time.monotonic()
            if self.seq >= published:
                self.lag_since = 0
                self.verified = True
            elif not self.lag_since:
                self.lag_since = self.checked
            await asyncio.sleep(0.25)

    async def run(self, app):
        from zmq.utils.monitor import parse_monitor_message

        ctx = zmq.asyncio.Context()
        sub = ctx.socket(zmq.SUB)
        sub.linger = 0
        sub.rcvhwm = 65536
        sub.setsockopt(zmq.SUBSCRIBE, b"")
        mon = sub.get_monitor_socket(
            events=zmq.EVENT_CONNECTED | zmq.EVENT_DISCONNECTED
        )
        sub.connect(self.cfg["endpoint"])

        async def monitor():
            while True:
                kind = parse_monitor_message(await mon.recv_multipart())["event"]
                if kind == zmq.EVENT_CONNECTED:
                    self.connected = True
                elif self.connected:
                    self.connected = False
                    raise ValueError("disconnect")

        async def receive():
            while True:
                self.apply(*await sub.recv_multipart())
                if self.seq % 128 == 0:
                    await asyncio.sleep(0)

        async def guard(coro):
            try:
                await coro
            except Exception as exc:
                self.fault = (
                    str(exc)
                    if type(exc) is ValueError and str(exc).isidentifier()
                    else type(exc).__name__
                )

        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=0.7), trust_env=False
        ) as client:
            tasks = [
                asyncio.create_task(guard(t))
                for t in (receive(), monitor(), self.watch(client))
            ]
            try:
                yield
            finally:
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                ctx.destroy(linger=0)


if __name__ == "__main__":
    index = Index(json.loads(Path(sys.argv[1]).read_bytes()))
    app = web.Application(client_max_size=4 << 20)
    app.cleanup_ctx.append(index.run)
    app.add_routes([web.get("/status", index.status), web.post("/tiers", index.query)])
    web.run_app(app, host="127.0.0.1", port=index.cfg["port"], access_log=None)
