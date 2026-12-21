# GLM 5.3 Flash on 6000D

This is an overlay for the pinned claim95 release kit. The kit retains the fenced offload mailbox and the 2324 GiB claim segment budget. The patch applies to the kit's source tree. The kit and runtime libraries stay in the build environment.

Run `bash build.sh /path/to/kit /path/to/zmq.h local/glm53flash-mooncake:claim95-events` on the offline build host. The script checks the base image, original binary, builder and input files. It builds a new image, verifies its checksums and exercises a single synthetic object in an isolated process. The production binary SHA256 is `3a67dfbe4ecf0cfed4300ddb7acec8743cbcd8ed07ce24bdec529a7f0ff20af9`.

Set `TOKMO_MC_REPLICA_EVENTS=1` together with `--enable_kv_events=true`, `--kv_events_emit_object_key=true` and a loopback endpoint. Include `/opt/glm53-kv-events/lib` if the launcher overrides LD_LIBRARY_PATH. Check the event stream for both media. With the option enabled the producer emits a transition for each completed replica under the accounting lock. Removing a memory replica leaves a committed disk replica valid. Without the option the original event path remains active.

Start the subscriber before the publisher. Check sequence continuity, capacity and clients after a restart. This build's V2 reconnect restores capacity and can start with an empty index. Do not assume old keys survive. Keep the previous image for rollback. Verify prefill and decode health before and after changing the Master.
