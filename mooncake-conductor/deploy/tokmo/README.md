# Prefill lookup adapters

Run one query endpoint on the same host as each trusted router. All
listeners are loopback only. The endpoint accepts MessagePack POST /query
and exposes aggregate counters at GET /status. No raw prompt or Store
objects are persisted. These clients never acquire leases or write to Store.

Run `python3 configure.py site.json out` with the deployment constants
from model-runtime-config. Each of k31, ds and glm supplies strings for
the corresponding __SITE_*__ substitutions. Python 3.11 or later, aiohttp,
msgpack and pyzmq are required. Keep site values and cluster topology out
of source control here. Validate the namespace and layout with a synthetic
cold request, a warm repeat and a distinct explicit cache salt after each
engine change. Do not use these profiles for other cache layouts.

| Entry | GPU source | Shared cache |
| --- | --- | --- |
| python3 out/k31.py | Conductor on 13333, p57 and p92, DCP8 | 512-token hashes, 24-block dense pages and checkpoint groups, all eight shards |
| python3 out/ds.py 1214 or 1017 | Relay group 8 from eight DP workers into Conductor on 13333 | 128-token contiguous prefix from each device hit |
| python3 out/glm.py | Local SUB binds each loopback GPU publisher, two groups of DP4 | 256-token hashes, recurrent state, 59-block MLA pages and eight SWA blocks |

K31 and DS run the native binary with TOKMO_CONDUCTOR_LOCAL_ONLY=1
and TOKMO_CONDUCTOR_TAGGED_MODEL set to the served model. Supply
TOKMO_K31_DCP8_LAYOUT only on K31. DS reads /bundle/sources.json
mapping each workerId_rank to [rank, source, target]. GLM serves the
same protocol directly because the Store and GPU number groups differently.
All tiers report cumulative, block-aligned prefix lengths.

Turn off enforcement before changing publishers. Refresh the actual endpoint
map on deployment changes. Rebuild the derived index after a gap and verify
event counts from every publisher before re-enabling admission. An incomplete
query must fall back to native routing. Sequence checks cannot recover
events published before subscription. Rediscovery happens on Shim load or
configuration reload. No periodic topology reconciliation is implied.
