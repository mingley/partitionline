#!/usr/bin/env bash
set -euo pipefail
: "${W:?}" "${READERS:?}" "${FIXED_SEED:?}" "${CANDIDATE:?}" "${KAFKA_DIST:?}"
: "${RDKAFKA_INCLUDE:?directory containing rdkafka.h}" "${RDKAFKA_LIBRARY:?absolute path to librdkafka 2.16.0}"
D=$(cd "$(dirname "$0")" && pwd)
cc -std=c11 -D_POSIX_C_SOURCE=200809L -O3 -Wall -Wextra -Werror -isystem "$RDKAFKA_INCLUDE" \
    -include "$D/queue_probe.h" "$D/../client-fetch-pages-20261203/readback.c" "$RDKAFKA_LIBRARY" \
    "-Wl,-rpath,$(dirname "$RDKAFKA_LIBRARY")" -o "$W/queue-driver"
for phase in 0 1; do
    bc=${BROKER_CPU_1:-3}; cc=${CLIENT_CPU_1:-4}
    if [[ $phase == 1 ]]; then bc=${BROKER_CPU_0:-0}; cc=${CLIENT_CPU_0:-1}; fi
    python3 -B "$D/queue.py" --kafka "$KAFKA_DIST" --operator "$CANDIDATE" --original "$READERS/bin/librdkafka" \
        --logged "$W/queue-driver" --results "$FIXED_SEED" --output "$W/queue-$phase" \
        --broker-cpu "$bc" --client-cpu "$cc" --phase "$phase" --rounds 36
done
