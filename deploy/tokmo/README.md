# Tokmo Mooncake releases

Build Store and Conductor from the same pinned `main` revision for a new
pool. Record the revision, build inputs, model layout and artifact digest
for each deployment. A branch update does not upgrade a running pool.

| Profile | Components to keep together |
| --- | --- |
| DeepSeek Flash | Store, Conductor, per-worker mappings and the event relay for that pool |
| Kimi K3.1 Pro | Store and the K31 DCP8 layout with every shard and checkpoint group |
| GLM 5.3 Flash | The two DP4 groups, their event subscriber and the [claim95 Master kit](glm53-flash/claim95/README.md) |

See the [event adapter instructions](../../mooncake-conductor/deploy/tokmo/events/README.md)
and [model layouts](../../mooncake-conductor/deploy/tokmo/README.md).
Keep site configuration and worker addresses outside the repository.
The claim95 patch targets the kit source. The generic Master has its own
per-medium events and does not supply the kit's mailbox and segment budget.

## Before upgrading an existing pool

* Match the Master, storage owners and all engine clients. The older B300
  revision `ea44752` has a two-field `ObjectMeta`. This source also encodes
  `shared_kv_allocation_id`. Their `PutEnd` and `BatchPutEnd` payloads do
  not decode across versions. A matching handshake version is insufficient.
  Use a separate pool for the new builds and retain the previous set for rollback.
* Exercise a cold write, warm read, disk replica creation and removal.
  Verify the payload and each medium's event stream. Check both capacity
  and object recovery across a restart before shifting traffic.
* Check the model's layout, publisher coverage and fallback path. Enable
  admission only when every eligible candidate can be evaluated.
