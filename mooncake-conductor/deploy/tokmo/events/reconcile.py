"""Bounded metadata backfill and ordered Mooncake event forwarding. Loopback only."""

import asyncio
import time
import json
import re
import struct
from collections import Counter
from pathlib import Path

import aiohttp
from aiohttp import web
import msgpack
import zmq
import zmq.asyncio

cfg = json.loads(Path("/bundle/site.json").read_bytes())
base = cfg["admin"]
match = re.compile(cfg["object_pattern"]).fullmatch
stats = Counter()
state = {"ready": False, "subscribed": False, "error": None, "phase": "wait"}
serial = 0
tail = []


def require(cond, reason):
    if not cond:
        raise RuntimeError(reason)


async def request(path, timeout=3):
    async with http.get(base + path, allow_redirects=False, timeout=timeout) as r:
        require(r.status == 200, "admin_status")
        return await r.read()


async def admin():
    value = json.loads(await request("/kv_events/status"))
    require(
        value["enabled"]
        and not value["dropped_events"]
        and not value.get("skipped_keyless_events", 0),
        "master_loss",
    )
    return value["published_batches"]


def validate(event):
    return (
        event["tenant_id"] == "default"
        and event["model_name"] == cfg["model"]
        and event["backend_id"] == cfg["backend"]
        and event["block_size"] == cfg["block"]
        and event["dp_rank"] == 0
        and event["event_type"] in ("stored", "removed", "cleared")
    )


def event_for(key, tier):
    stats["synthetic"] += 1
    return dict(
        event_id=stats["synthetic"],
        timestamp=int(time.time() * 1000),
        event_type="stored",
        type="BlockStored",
        model_name=cfg["model"],
        block_size=cfg["block"],
        additional_salt=None,
        lora_name=None,
        tenant_id="default",
        backend_id=cfg["backend"],
        medium=tier,
        dp_rank=0,
        group_id=None,
        object_key=key,
        seq_hashes=[],
        block_hashes=[],
        session_id=None,
        base_block_idx=None,
        parent_hash=None,
        token_ids=None,
        parent_block_hash=None,
    )


async def forward(events):
    global serial
    if not events:
        return
    serial += 1
    stamp = events[0]["timestamp"]
    for event in events:
        event["timestamp"] = stamp
    raw = msgpack.packb([stamp, events, 0])
    await asyncio.wait_for(pub.send_multipart([b"", struct.pack(">Q", serial), raw]), 2)
    stats["forwarded"] += len(events)


async def receive():
    while True:
        topic, seq, payload = await sub.recv_multipart()
        seq = int.from_bytes(seq, "big")
        if seq <= stats["base"]:
            continue
        require(seq == stats["seen"] + 1, "master_gap")
        stats["seen"] = seq
        _, entries, dp = msgpack.unpackb(payload)
        require(dp == 0 and not topic, "format")
        out = []
        for event in entries:
            require(validate(event), "domain")
            if event["event_type"] == "cleared":
                require(state["phase"] == "live", "clear_on_snapshot")
            elif not match(event["object_key"]):
                stats["other_layout"] += 1
                continue
            out.append(event)
        if not out:
            continue
        stats["live_events"] += len(out)
        if state["phase"] == "live":
            await forward(out)
        else:
            stats["queued"] += len(out)
            require(stats["queued"] <= cfg["max_delta"], "delta_limit")
            tail.append(out)


async def guard():
    last = stats["base"]
    while True:
        n = await admin()
        require(n >= last, "publisher_restart")
        stats["published"] = last = n
        if n > stats["seen"]:
            for _ in range(20):
                await asyncio.sleep(0.05)
                if stats["seen"] >= n:
                    break
            require(stats["seen"] >= n, "publisher_lag")
        stats["checked_ms"] = int(time.time() * 1000)
        await asyncio.sleep(0.5)


async def watch_sub():
    while True:
        await pub.recv()
        require(False, "subscriber_changed")


async def snapshot():
    state["phase"] = "scan"
    d = await request("/metrics")
    n = next(
        int(line.split()[1])
        for line in d.splitlines()
        if line.startswith(b"master_key_count ")
    )
    require(n <= cfg["max_keys"], "snapshot_limit")
    async with http.get(base + "/get_all_keys", timeout=30, allow_redirects=False) as r:
        require(r.status == 200, "keys_status")
        keys = []
        async for b in r.content:
            key = b.rstrip(b"\n").decode()
            stats["scanned"] += 1
            if match(key):
                keys.append(key)
            if stats["scanned"] % 4000 == 0:
                await asyncio.sleep(0.001)
            require(stats["scanned"] <= cfg["max_keys"], "scan_limit")
    stats["valid"] = len(keys)
    require(not n or stats["scanned"] > 0, "empty_snapshot")
    state["phase"] = "metadata"
    # Check exact tier once per old key. Never infer RAM or disk from existence alone.
    size = cfg["batch"]
    for offset in range(0, len(keys), size):
        batch = keys[offset : offset + size]
        start = time.monotonic()
        for attempt in range(4):
            try:
                j = json.loads(
                    await request("/batch_query_keys?keys=" + ",".join(batch), 5)
                )
                require(j["success"] and set(j["data"]) == set(batch), "partial")
                break
            except (aiohttp.ClientError, asyncio.TimeoutError):
                if attempt == 3:
                    raise
                await asyncio.sleep(0.5)
        events = []
        for k, row in j["data"].items():
            if row["ok"] is False:
                require(row["error"] == "OBJECT_NOT_FOUND", "lookup_error")
                stats["expired"] += 1
                continue
            ram = bool(row.get("values"))
            disk = bool(row.get("local_disk_values") or row.get("disk_values"))
            require(ram or disk, "tier_error")
            if ram:
                events.append(event_for(k, "cpu"))
                stats["cpu"] += 1
            if disk:
                events.append(event_for(k, "disk"))
                stats["disk"] += 1
        await forward(events)
        stats["processed"] += len(batch)
        took = time.monotonic() - start
        stats["max_batch_ms"] = max(stats["max_batch_ms"], int(took * 1000))
        await asyncio.sleep(
            max(0.003, 1 / cfg["qps"] - took, took * 2 if took > 0.015 else 0)
        )
    keys.clear()
    state["phase"] = "replay"
    while tail:
        delta = tail[:]
        tail.clear()
        for batch in delta:
            await forward(batch)
    state["phase"] = "live"
    await asyncio.sleep(0.5)
    n = await admin()
    for i in range(30):
        if stats["seen"] >= n:
            break
        await asyncio.sleep(0.1)
    require(stats["seen"] >= n, "lag")
    state["ready"] = True


async def run():
    global http, sub, pub
    ctx = zmq.asyncio.Context.instance()
    pub = ctx.socket(zmq.XPUB)
    pub.setsockopt(zmq.XPUB_NODROP, 1)
    pub.setsockopt(zmq.XPUB_VERBOSE, 1)
    pub.setsockopt(zmq.SNDHWM, 4096)
    pub.bind(cfg["out"])
    tasks = []
    try:
        require(await pub.recv() == b"\x01", "invalid_subscriber")
        state["subscribed"] = True
        sub = ctx.socket(zmq.SUB)
        sub.setsockopt(zmq.RCVHWM, 65536)
        sub.setsockopt(zmq.SUBSCRIBE, b"")
        sub.connect(cfg["source"])
        async with aiohttp.ClientSession(trust_env=False) as http:
            await asyncio.sleep(0.5)
            stats["seen"] = stats["base"] = await admin()
            tasks = [
                asyncio.create_task(fn())
                for fn in (receive, guard, watch_sub, snapshot)
            ]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            for t in done:
                t.result()
    except Exception as exc:
        state.update(
            ready=False,
            phase="failed",
            error=str(exc)
            if type(exc) is RuntimeError and str(exc).isidentifier()
            else type(exc).__name__,
        )
        print("paused", state["error"], flush=True)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        pub.close(0)
        if "sub" in globals():
            sub.close(0)


async def status(request):
    return web.json_response(dict(state, **stats, seq=serial))


async def runner(app):
    task = asyncio.create_task(run())
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


if __name__ == "__main__":
    app = web.Application()
    app.cleanup_ctx.append(runner)
    app.add_routes([web.get("/status", status)])
    web.run_app(app, host="127.0.0.1", port=cfg["status_port"], access_log=None)
