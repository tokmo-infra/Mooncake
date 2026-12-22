"""Single object functional check. Only usable inside a network-none container."""

import ctypes as ct
import hashlib
import json
import os
import subprocess as sp
import time
from pathlib import Path
from urllib import request
import msgpack

assert (
    __debug__
    and {p.name for p in Path("/sys/class/net").iterdir() if p.is_dir()}
    <= {"lo", "tunl0"}
    and len(Path("/proc/net/route").read_text().splitlines()) == 1
)
assert not Path("/tmp/smoke-disk").exists()
Path("/tmp/smoke-disk").mkdir()
os.environ.update(
    TOKMO_MC_REPLICA_EVENTS="1",
    MC_TCP_BIND_ADDRESS="127.0.0.1",
    MOONCAKE_OFFLOAD_FILE_STORAGE_PATH="/tmp/smoke-disk",
    MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES=str(16 << 20),
    MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=str(240 << 20),
    MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=str(224 << 20),
    MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS="2",
    MOONCAKE_OFFLOAD_USE_URING="false",
    MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS="true",
    MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION="false",
)

lib = ct.CDLL("libzmq.so.5")
ptr = ct.c_void_p
lib.zmq_ctx_new.restype = ptr
lib.zmq_socket.restype = ptr
ctx = ptr(lib.zmq_ctx_new())
z = ptr(lib.zmq_socket(ctx, 2))
assert not lib.zmq_setsockopt(z, 6, b"", 0)
endpoint = "tcp://127.0.0.1:19360"
assert not lib.zmq_connect(z, endpoint.encode())
args = [
    "--rpc_address=127.0.0.1",
    "--rpc_port=63341",
    "--metrics_host=127.0.0.1",
    "--metrics_port=63343",
    "--enable_http_metadata_server=true",
    "--http_metadata_server_host=127.0.0.1",
    "--http_metadata_server_port=63342",
    "--enable_offload=true",
    "--offload_on_evict=false",
    "--enable_fenced_offload_mailbox=true",
    "--offload_claim_segment_budget_gib=2324",
    "--default_kv_lease_ttl=300",
    "--enable_kv_events=true",
    "--kv_events_bind_endpoint=" + endpoint,
    "--kv_events_backend_id=glm53flash-shared",
    "--kv_events_model_name=glm-5.3-flash",
    "--kv_events_block_size=256",
    "--kv_events_tenant_id=default",
    "--kv_events_emit_object_key=true",
    "--logtostderr=true",
]
url = request.build_opener(request.ProxyHandler({}))


def status():
    with url.open("http://127.0.0.1:63343/kv_events/status", timeout=2) as resp:
        return json.load(resp)


buf = ct.create_string_buffer(65536)
key = (
    "tier-test@model@tp_rank:0@pcp0@dcp0@pp_rank:0@group:0@"
    + hashlib.sha256(b"functional-test").hexdigest()
)
events = []


def drain():
    while lib.zmq_recv(z, buf, len(buf), 1) == 0:
        assert lib.zmq_recv(z, buf, len(buf), 1) == 8
        seq = int.from_bytes(buf.raw[:8], "big")
        size = lib.zmq_recv(z, buf, len(buf), 1)
        assert 0 < size < len(buf)
        _, batch, dp = msgpack.unpackb(buf.raw[:size])
        for e in batch:
            assert e["object_key"] == key
            events.append((e["event_type"], e["medium"]))
            print(
                "TEST",
                seq,
                dp,
                {
                    k: e.get(k)
                    for k in [
                        "event_type",
                        "medium",
                        "dp_rank",
                        "model_name",
                        "block_size",
                        "tenant_id",
                        "backend_id",
                    ]
                },
                flush=True,
            )


with open("/tmp/tier.log", "w") as log:
    # Import after setting the native offload configuration.
    from mooncake.store import MooncakeDistributedStore

    m = sp.Popen(
        ["/opt/mooncake/bin/mooncake_master", *args], stdout=log, stderr=sp.STDOUT
    )
    try:
        for _ in range(50):
            try:
                if status()["enabled"]:
                    break
            except OSError:
                time.sleep(0.2)
        log2 = open("/tmp/owner.log", "w")
        owner = sp.Popen(
            [
                "/opt/mooncake/bin/mooncake_client",
                "--master_server_address=127.0.0.1:63341",
                "--metadata_server=http://127.0.0.1:63342/metadata",
                "--protocol=tcp",
                "--host=127.0.0.1",
                "--port=63344",
                "--global_segment_size=134217728",
                "--local_buffer_size=0",
                "--enable_http_server=true",
                "--http_port=63345",
                "--enable_offload=true",
                "--start_offload_rpc_server=true",
                "--logtostderr=true",
            ],
            stdout=log2,
            stderr=sp.STDOUT,
        )
        time.sleep(3)
        assert owner.poll() is None
        store = MooncakeDistributedStore()
        assert (
            store.setup(
                "127.0.0.1",
                "http://127.0.0.1:63342/metadata",
                0,
                16 << 20,
                "tcp",
                "",
                "127.0.0.1:63341",
                None,
                False,
            )
            == 0
        )
        time.sleep(1)
        data = b"functional-test" * 2048
        assert store.put(key, data) == 0
        for j in range(50):
            time.sleep(0.4)
            drain()
            rows = store.batch_get_replica_desc([key]).get(key, [])
            if j % 10 == 0:
                print("TEST", status(), len(rows), flush=True)
            if len(events) >= 2 and len(rows) >= 2:
                break
        assert any(d.is_memory_replica() for d in rows)
        assert any(d.is_disk_replica() or d.is_local_disk_replica() for d in rows)
        assert store.get(key) == data
        time.sleep(1.2)
        assert store.remove(key) == 0
        time.sleep(0.6)
        drain()
        assert not status()["dropped_events"] and len(events) == 4
        assert set(events) == {
            (op, t) for op in ("stored", "removed") for t in ("cpu", "disk")
        }
        store.close()
        print("TEST PASS")
    except BaseException:
        if Path("/tmp/owner.log").exists():
            print(Path("/tmp/owner.log").read_text(errors="replace")[-1350:])
        print(Path("/tmp/tier.log").read_text(errors="replace")[-1750:])
        raise
    finally:
        lib.zmq_close(z)
        lib.zmq_ctx_term(ctx)
        if "owner" in globals():
            owner.terminate()
            try:
                owner.wait(4)
            except sp.TimeoutExpired:
                owner.kill()
        m.terminate()
        try:
            m.wait(5)
        except sp.TimeoutExpired:
            m.kill()
