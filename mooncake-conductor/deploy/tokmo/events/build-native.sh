#!/usr/bin/env bash
# Pass an immutable DS runtime image and the include directories used to build it.
set -euo pipefail
image=${1:?DS image ID}
test "$(docker image inspect --format '{{.Id}}' "$image")" = "$image"
msgpack=$(realpath "${2:?msgpack include directory}")
zmq=$(realpath "${3:?libzmq include directory}")
test -r "$msgpack/msgpack.hpp"
test -r "$zmq/zmq.h"
src=$(cd "$(dirname "$0")" && pwd)
test ! -e "$src/ds_tiers.so"
tmp=$(mktemp -d)
cp "$src/ds_tiers.cc" "$tmp/"
docker run --rm --pull never --network none --cpus=3 --memory=6g --pids-limit=128 --cap-drop=ALL --security-opt=no-new-privileges -e NVIDIA_VISIBLE_DEVICES=void --volume "$tmp:/build" --volume "$msgpack:/build/tool/msgpack/include:ro" --volume "$zmq:/build/zmq:ro" --entrypoint bash "$image" -ec '
cd /build
g++ -DMSGPACK_NO_BOOST -std=c++17 -shared -O3 -fPIC -fvisibility-inlines-hidden -pthread -Itool/msgpack/include -Izmq -o ds_tiers.so ds_tiers.cc -l:libzmq.so.5
ldd ds_tiers.so|grep zmq
sha256sum ds_tiers.so'
cp "$tmp/ds_tiers.so" "$src/"
cd "$src" && python3 -B test_store.py -v
