"""Exercise the GLM query handler without a Master or GPU publishers."""

import json
import runpy
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

import msgpack
from aiohttp import web


class GlmReadinessTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        here = Path(__file__).resolve().parent
        with tempfile.TemporaryDirectory() as tmp:
            bundle = Path(tmp)
            pool = {"mode": "events", "admin": "http://127.0.0.1", "index": 1}
            (bundle / "site.json").write_text(json.dumps({"pool": pool}))
            (bundle / "tier_lookup.py").write_bytes(
                (here / "tier_lookup.py").read_bytes()
            )
            source = (here / "glm.py.in").read_text()
            source = source.replace("__SITE_GLM_PREFIX__", "test")
            source = source.replace("__SITE_GLM_HOST__", "127.0.0.1")
            adapter = bundle / "glm.py"
            adapter.write_text(source.replace("/bundle/", bundle.as_posix() + "/"))
            self.module = runpy.run_path(str(adapter))

    async def query(self, connected, invalid=()):
        for i, rank in enumerate(self.module["ranks"]):
            rank.connected = i in connected
            rank.seq = 1 if rank.connected else None
            rank.invalid = i in invalid

        # A prompt shorter than one block never requires a Store request.
        payload = msgpack.packb(
            dict(
                model="glm-5.3-flash",
                tenant_id="default",
                block_size=256,
                token_ids=[1, 2],
                cache_salt="",
            )
        )
        session = self.module["session_key"]

        class Request:
            content_type = "application/msgpack"
            headers = {}
            app = {session: None}

            async def read(self):
                return payload

        response = await self.module["handle"](Request())
        self.assertEqual(response.status, 200)
        result = msgpack.unpackb(response.body)["instances"]
        return {
            (url, int(dp)) for url, row in result.items() for dp in row["rank_matches"]
        }

    async def test_healthy_group_stays_available_while_peer_drains(self):
        for connected in (range(8), range(4), range(4, 8)):
            with self.subTest(connected=connected):
                self.assertEqual(
                    await self.query(connected),
                    {
                        (f"http://127.0.0.1:{28683 + 10 * (i // 4)}", i % 4)
                        for i in connected
                    },
                )

    async def test_invalid_rank_is_omitted(self):
        ranks = await self.query(range(8), invalid={5})
        self.assertEqual(len(ranks), 7)
        self.assertNotIn(("http://127.0.0.1:28693", 1), ranks)

    async def test_disconnect_during_lookup_rejects_stale_hits(self):
        async def disconnect(*args):
            self.module["ranks"][0].connected = False
            return 0, 0

        with patch.dict(self.module["query"].__globals__, storage=disconnect):
            with self.assertRaises(web.HTTPServiceUnavailable):
                await self.query(range(8))

    async def test_no_valid_rank_returns_unavailable(self):
        with self.assertRaises(web.HTTPServiceUnavailable):
            await self.query([])
        with self.assertRaises(web.HTTPServiceUnavailable):
            await self.query(range(8), invalid=range(8))


if __name__ == "__main__":
    unittest.main()
