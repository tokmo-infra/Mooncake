"""Check separate replicas, pool isolation, invalid snapshots and sequence gaps."""

from collections import Counter
from contextvars import ContextVar
import ctypes as c
from pathlib import Path
import time
import unittest

import msgpack
import zmq

from tiers import Index
from tier_lookup import StoreView

KEY = "test@group:0@" + "aa" * 32
PROFILE = dict(
    model="demo",
    block=128,
    prefix="test",
    groups=["0"],
    backend="store",
    max_entries=10,
)


def frames(seq, op="stored", medium="disk"):
    row = dict(
        event_type=op,
        object_key=KEY,
        backend_id="store",
        tenant_id="default",
        dp_rank=0,
        model_name="demo",
        block_size=128,
        medium=medium,
    )
    return [b"", seq.to_bytes(8, "big"), msgpack.packb([0, [row], 0])]


class StoreTest(unittest.TestCase):
    def test_independent_replicas(self):
        view = Index(PROFILE)
        for i, (action, medium, value) in enumerate(
            [
                ("stored", "cpu", 2),
                ("stored", "disk", 3),
                ("removed", "cpu", 1),
                ("removed", "cpu", 1),
                ("removed", "disk", 0),
            ],
            start=1,
        ):
            view.apply(*frames(i, action, medium))
            self.assertEqual(view.levels.get(view.parse(KEY), 0), value)
        with self.assertRaisesRegex(ValueError, "sequence_gap"):
            view.apply(*frames(i + 2))

    @unittest.skipUnless(Path("ds_tiers.so").exists(), "build native DS library first")
    def test_native(self):
        lib = c.CDLL("./ds_tiers.so")
        lib.tiers_start.argtypes = [c.c_char_p] * 4 + [c.c_uint64, c.c_int]
        ctx = zmq.Context()
        pub = ctx.socket(zmq.XPUB)
        port = pub.bind_to_random_port("tcp://127.0.0.1")
        with ctx, pub:
            endpoint = f"tcp://127.0.0.1:{port}".encode()
            self.assertEqual(
                0, lib.tiers_start(endpoint, b"test@group:0@", b"store", b"demo", 10, 0)
            )
            self.assertTrue(pub.poll(3000))
            self.assertEqual(pub.recv(), bytes([1]))
            counters = (c.c_uint64 * 12)()
            result = c.create_string_buffer(1)
            key = bytes.fromhex("aa" * 32)

            def wait_for(field, expected):
                for _ in range(300):
                    lib.tiers_stats(counters)
                    if counters[field] == expected:
                        return
                    time.sleep(0.01)
                self.fail(list(counters))

            for i, (op, medium, expected) in enumerate(
                [
                    ("stored", "disk", 1),
                    ("stored", "cpu", 2),
                    ("removed", "cpu", 1),
                    ("removed", "disk", 0),
                    ("stored", "disk", 1),
                    ("cleared", "disk", 0),
                ],
                start=1,
            ):
                pub.send_multipart(frames(i, op, medium))
                wait_for(0, i)
                self.assertEqual(0, lib.tiers_query(key, c.c_size_t(1), result))
                self.assertEqual(result.raw[0], expected)
            pub.send_multipart(frames(i + 2))
            wait_for(10, 20)
            self.assertNotEqual(0, lib.tiers_query(key, c.c_size_t(1), result))


class LookupTest(unittest.IsolatedAsyncioTestCase):
    async def test_missing_or_partial_response(self):
        calls = []

        class Fake:
            status = 200

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                pass

            def post(self, url, **kwargs):
                calls.append(url)
                return self

            def get(self, url, **kwargs):
                calls.append(url)
                return self

            async def read(self):
                return self.payload

            async def json(self, **kwargs):
                return dict(success=True, data={KEY: 1})

        def valid(ok):
            if not ok:
                raise ValueError()

        client = Fake()
        view = StoreView(
            dict(index=1234, admin="http://store-a", mode="events"),
            ContextVar("timeout", default=1),
            Counter(),
        )

        async def query():
            return [v async for v in view.probe(client, [KEY], int, valid)]

        client.payload = bytes([2])
        self.assertEqual([2], await query())
        self.assertEqual(len(calls), 1)
        client.payload = b""
        self.assertEqual([1], await query())
        self.assertEqual(len(calls), 3)
        self.assertTrue(calls[-1].startswith("http://store-a/"))
        self.assertEqual(view.counts["index_fallback"], 1)


if __name__ == "__main__":
    unittest.main()
