#!/usr/bin/env bash
# Compile the release overlay in a private scratch copy of the vendor kit.
set -euo pipefail
umask 077
src=$(realpath "${1:?supply the claim95 release kit}")
zmq=$(realpath "${2:?supply the pinned zmq.h}")
target=${3:-local/glm53flash-mooncake:claim95-events}
here=$(cd "$(dirname "$0")" && pwd)
base=local/glm53flash-mooncake:claim95-99a0ae31
builder=sha256:228a1edcbb377a5c8ac8e87cfaff5c50a73485aacaa635b949521cce3d89b0fb
test "$(docker image inspect --format '{{.Id}}' "$base")" = sha256:389db227df31a1e68f941d722a335da8723176f9d6a9d3660cc384a8b892bfae
test "$(docker image inspect --format '{{.Id}}' "$builder")" = "$builder"
test "$(sha256sum "$src/layer/mooncake_master" | cut -c1-64)" = eee00937373e20b594631d57dbdd7596684015db88b96ef67b23f0ea0b0a8f48
test -z "$(docker image ls --quiet "$target")"
work=$(mktemp -d "${TMPDIR:-/tmp}/claim95-events.XXXXXXXX")
echo "Build workspace $work"
cd "$work"
cp -a "$src"/{src,tool,sysdeps,debs,build-cuda-abi3.sh,inject-cuda-abi3.sh} .
mkdir -p zmq image/lib
cp "$zmq" zmq/zmq.h
sed -i 's|-DCMAKE_BUILD_TYPE=Release|-DCMAKE_BUILD_TYPE=Release -DENABLE_KV_EVENTS=ON -DMOONCAKE_LIBZMQ_INCLUDE_DIR=/work/zmq -DMOONCAKE_LIBZMQ_LIBRARY=/lib/x86_64-linux-gnu/libzmq.so.5|;s/--parallel 12/--parallel 8/' build-cuda-abi3.sh
sha256sum --check --quiet "$here/inputs.sha256"
(cd src && git apply --check "$here/replica-events.patch" && git apply "$here/replica-events.patch")
docker run --rm --pull=never --network=none --cap-drop=NET_RAW --security-opt no-new-privileges -e NVIDIA_VISIBLE_DEVICES=void --cpus=9 --memory=48g --pids-limit=1024 --volume "$work:/work" --entrypoint /bin/bash "$builder" -ec '
cd /work
bash inject-cuda-abi3.sh > build.log 2>&1
grep "^ENABLE_KV_EVENTS:BOOL=ON" build-cuda/CMakeCache.txt
cp build-cuda/mooncake-store/src/mooncake_master image/
for lib in libzmq.so.5 libpgm-5.3.so.0 libnorm.so.1 libsodium.so.23 libbsd.so.0 libmd.so.0 libgssapi_krb5.so.2 libkrb5.so.3 libk5crypto.so.3 libcom_err.so.2 libkrb5support.so.0 libkeyutils.so.1; do
  cp -L /lib/x86_64-linux-gnu/$lib image/lib/$lib
done'
cp "$here/Dockerfile" image/
docker build --pull=false --network=none -t "$target" image
docker run --rm -i --pull=never --network=none --memory=3g --cpus=2 --pids-limit=512 --cap-drop=ALL --tmpfs /tmp:size=500m -e NVIDIA_VISIBLE_DEVICES=void --mount type=bind,src=/usr/lib/x86_64-linux-gnu/libcuda.so.1,dst=/usr/lib/x86_64-linux-gnu/libcuda.so.1,readonly --entrypoint python3 "$target" -IBu - < "$here/test_tiers.py"
sha256sum image/mooncake_master
