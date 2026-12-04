#!/usr/bin/env bash
set -euo pipefail
: "${W:?work directory}" "${BEFORE:?preceding operator}" "${CANDIDATE:?candidate operator}" "${SHORT_SEED:?stopped Java-written RF1 histories}"
D=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$W/stages"
cc -std=c11 -fPIC -shared -O2 -Wall -Wextra -Werror -o "$W/stages/sample.so" "$D/sample.c" -ldl
peers=(before candidate); modes=(plain sampled)
for phase in 0 1; do
    bc=${BROKER_CPU_0:-0}; cc=${CLIENT_CPU_0:-1}
    if [[ $phase == 1 ]]; then bc=${BROKER_CPU_1:-3}; cc=${CLIENT_CPU_1:-4}; fi
    for block in 0 1 2 3; do
        for slot in 0 1; do
            peer=${peers[$(((phase + block + slot) % 2))]}
            op=$BEFORE
            if [[ $peer == candidate ]]; then op=$CANDIDATE; fi
            for order in 0 1; do
                mode=${modes[$(((phase + block + slot + order) % 2))]}
                flags=()
                if [[ $mode == sampled ]]; then flags+=(--sampler "$W/stages/sample.so"); fi
                python3 -B "$D/wire.py" --fresh "$SHORT_SEED" --identity "$SHORT_SEED/native-identity.json" \
                    --fixtures "$D/../rf1-fetch-readback-20261203" --operator "$op" --client-cpu "$cc" \
                    --broker-cpu "$bc" --phase "$phase" --rounds 8 "${flags[@]}" --output "$W/stages/$phase-$block-$peer-$mode"
            done
        done
    done
done
