"""Forward the original MessagePack to Conductor with a bounded wait for a slot."""

import asyncio
import time
import json
from collections import Counter
from pathlib import Path
import aiohttp
from aiohttp import web

stats = Counter()
lease = Path("/health/ready.json")


def readiness():
    try:
        data = json.loads(lease.read_bytes())
        if 0 <= time.time() - data["at"] < 5:
            return data["ready"], data["reason"]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return False, "no_heartbeat"


async def status(req):
    active, reason = readiness()
    return web.json_response(dict(stats, ready=active, reason=reason))


async def query(req):
    try:
        limit = int(req.headers.get("x-tokmo-lookup-concurrency", "16"))
        millis = int(req.headers.get("x-tokmo-estimate-timeout-ms", "1000"))
        if (
            not 1 <= limit <= 64
            or not 100 <= millis <= 2000
            or req.content_type != "application/msgpack"
        ):
            raise ValueError()
    except ValueError:
        raise web.HTTPBadRequest() from None
    if stats["pending"] >= 1024:
        stats["overload"] += 1
        raise web.HTTPServiceUnavailable()
    stats.update(pending=1)
    stats["peak_pending"] = max(stats["pending"], stats["peak_pending"])
    stats["timeout_ms"] = millis
    stats["lookup_limit"] = limit
    t = time.monotonic()
    try:
        async with asyncio.timeout(0.0009 * millis):
            raw = await req.read()
            active, reason = readiness()
            port = 13338 if active else 13335
            if not active and reason in (
                "relay",
                "engine",
                "index",
                "generation",
                "no_heartbeat",
            ):
                stats["unavailable"] += 1
                raise web.HTTPServiceUnavailable()
            bound = limit if active else min(4, limit)
            async with slots:
                await slots.wait_for(lambda: stats["running"] < bound)
                stats["running"] += 1
                stats["peak_inflight"] = max(stats["running"], stats["peak_inflight"])
            try:
                if readiness()[0] != active:
                    raise web.HTTPServiceUnavailable()
                async with req.app[k].post(
                    "http://127.0.0.1:" + str(port) + "/query",
                    data=raw,
                    headers={"Content-Type": "application/msgpack"},
                    allow_redirects=False,
                ) as r:
                    if r.status != 200:
                        raise ValueError()
                    data = await r.read()
                if not data or len(data) > 2**20 or readiness()[0] != active:
                    raise ValueError()
            finally:
                async with slots:
                    stats["running"] -= 1
                    slots.notify(1)
    except (TimeoutError, ValueError, aiohttp.ClientError, web.HTTPException) as exc:
        stats["failed_" + type(exc).__name__] += 1
        raise web.HTTPServiceUnavailable() from None
    finally:
        stats["pending"] -= 1
    ms = round((time.monotonic() - t) * 1000, 2)
    stats["max_ms"] = max(ms, stats["max_ms"])
    stats["ms"] += ms
    stats["events" if active else "live_lookup"] += 1
    stats["ok"] += 1
    return web.Response(body=data, content_type="application/msgpack")


k = web.AppKey("client", aiohttp.ClientSession)


async def client(app):
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=64),
        trust_env=False,
        timeout=aiohttp.ClientTimeout(total=2),
    ) as session:
        app[k] = session
        yield


if __name__ == "__main__":
    slots = asyncio.Condition()
    app = web.Application(client_max_size=8 * 1024 * 1024)
    app.cleanup_ctx.append(client)
    app.add_routes([web.post("/query", query), web.get("/status", status)])
    web.run_app(app, host="127.0.0.1", port=13336, access_log=None)
