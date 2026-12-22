"""Loopback-only native DS event reader. Shadow mode can never serve lookups."""

import asyncio
import ctypes as c
import json
import time
from collections import Counter
from pathlib import Path
import aiohttp
from aiohttp import web
import msgpack

lib = c.CDLL("/bundle/ds_tiers.so")
cfg = json.loads(Path("/bundle/site.json").read_bytes())
prefix = cfg["prefix"] + "@group:0@"
shadow = cfg["shadow"]
names = "seq initial received entries stored_cpu removed_cpu stored_disk removed_disk other connected error cleared".split()
lib.tiers_start.argtypes = [c.c_char_p] * 4 + [c.c_uint64, c.c_int]
lib.tiers_query.argtypes = [c.c_char_p, c.c_size_t, c.c_char_p]
lib.tiers_stats.argtypes = [c.POINTER(c.c_uint64)]
lib.tiers_stats.restype = None
stats = Counter()
last = published = lag = 0
failure = None


def status():
    buf = (c.c_uint64 * len(names))()
    lib.tiers_stats(buf)
    counts = dict(zip(names, buf))
    ready = bool(
        not shadow
        and not failure
        and not counts["error"]
        and counts["connected"]
        and time.monotonic() - last < 1.5
        and published - counts["seq"] < 32
        and (not lag or time.monotonic() - lag < 0.4)
    )
    return dict(
        counts, **stats, ready=ready, fault=failure, shadow=shadow, published=published
    )


async def watch():
    global last, published, failure, lag
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=0.8), trust_env=False
    ) as client:
        while True:
            try:
                async with client.get(
                    cfg["admin"] + "/kv_events/status", allow_redirects=False
                ) as r:
                    state = await r.json(content_type=None)
                if state["enabled"]:
                    if (
                        state["dropped_events"]
                        or state.get("skipped_keyless_events")
                        or state["published_batches"] < published
                    ):
                        failure = "master_loss"
                    published = state["published_batches"]
                    last = time.monotonic()
                    if status()["seq"] >= published:
                        lag = 0
                    elif not lag:
                        lag = last
                elif last:
                    failure = "disabled"
            except (
                OSError,
                aiohttp.ClientError,
                asyncio.TimeoutError,
                ValueError,
                KeyError,
            ):
                last = 0
            await asyncio.sleep(0.25)


async def get(req):
    return web.json_response(status())


async def query(req):
    raw = await req.read()
    if not status()["ready"]:
        raise web.HTTPServiceUnavailable()
    try:
        keys = msgpack.unpackb(raw)
        if not isinstance(keys, list) or not 0 < len(keys) <= 8192:
            raise ValueError
        parts = []
        for k in keys:
            if not k.startswith(prefix) or len(k) != len(prefix) + 64:
                raise ValueError
            h = bytes.fromhex(k[len(prefix) :])
            if len(h) != 32:
                raise ValueError
            parts.append(h)
    except (ValueError, AttributeError, TypeError):
        raise web.HTTPBadRequest() from None
    out = c.create_string_buffer(len(keys))
    if lib.tiers_query(b"".join(parts), len(keys), out) or not status()["ready"]:
        raise web.HTTPServiceUnavailable()
    stats["queries"] += 1
    stats["keys"] += len(keys)
    return web.Response(body=out.raw)


async def setup(app):
    if lib.tiers_start(
        cfg["endpoint"].encode(),
        prefix.encode(),
        cfg["backend"].encode(),
        cfg["model"].encode(),
        cfg["max_entries"],
        int(shadow),
    ):
        raise RuntimeError("native initialization failed")
    task = asyncio.create_task(watch())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


app = web.Application(client_max_size=4 << 20)
app.cleanup_ctx.append(setup)
app.add_routes([web.get("/status", get), web.post("/tiers", query)])
web.run_app(app, host="127.0.0.1", port=cfg["port"], access_log=None)
