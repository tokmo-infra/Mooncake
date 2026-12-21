FROM local/glm53flash-mooncake:claim95-99a0ae31
COPY lib/ /opt/glm53-kv-events/lib/
COPY mooncake_master /opt/mooncake/bin/mooncake_master
ENV LD_LIBRARY_PATH=/opt/glm53-store-lib:/opt/glm53-kv-events/lib:/usr/local/nvidia/lib:/usr/local/nvidia/lib64:/usr/local/cuda/lib64
RUN set -eu; cd /; grep -v '  opt/mooncake/bin/mooncake_master$' opt/glm53-store-release/SHA256SUMS > /tmp/new-sums; sha256sum opt/mooncake/bin/mooncake_master opt/glm53-kv-events/lib/* >> /tmp/new-sums; mv /tmp/new-sums opt/glm53-store-release/SHA256SUMS; sha256sum -c opt/glm53-store-release/SHA256SUMS
