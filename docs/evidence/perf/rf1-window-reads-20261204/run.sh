#!/usr/bin/env bash
# Replay the short Fetch, rotated fresh histories and fixed Java/C reader workloads.
set -euo pipefail
: "${W:?new output directory}" "${BEFORE:?preceding operator}" "${CANDIDATE:?candidate operator}"
: "${SHORT_SEED:?six stopped Java-written RF1 histories}" "${FIXED_SEED:?matched stopped RF1 and Apache histories}"
: "${KAFKA_DIST:?Apache Kafka 4.4.0 distribution}" "${READERS:?build directory containing java/ and bin/librdkafka}"
if [[ -e "$W" ]]; then echo "Output already exists: $W" >&2; exit 1; fi
mkdir -p "$W/wire"
W=$(cd "$W" && pwd)
SHORT_SEED=$(cd "$SHORT_SEED" && pwd)
ln -s "$SHORT_SEED" "$W/seed"
D=$(cd "$(dirname "$0")" && pwd)
fixed="$D/../rf1-catchup-20261204"
identity="$SHORT_SEED/native-identity.json"
broker0=${BROKER_CPU_0:-0}; client0=${CLIENT_CPU_0:-1}
broker1=${BROKER_CPU_1:-3}; client1=${CLIENT_CPU_1:-4}

wire() {
    python3 -B "$D/wire.py" --fresh "$SHORT_SEED" --identity "$identity" \
        --fixtures "$D/../rf1-fetch-readback-20261203" "$@"
}
for peer in before candidate; do
    op=$BEFORE; dest=disk-probe
    if [[ $peer == candidate ]]; then op=$CANDIDATE; dest=candidate-probe; fi
    wire --operator "$op" --client-cpu "$client0" --broker-cpu "$broker0" \
        --phase 0 --rounds 3 --trace --output "$W/$dest"
done
orders=("before candidate copy" "candidate copy before" "copy before candidate" "copy candidate before" "candidate before copy" "before copy candidate")
for phase in 0 1; do
    bc=$broker0; cc=$client0
    if [[ $phase == 1 ]]; then bc=$broker1; cc=$client1; fi
    for block in 0 1 2 3 4 5; do
        read -r -a order <<< "${orders[$(((phase + block) % 6))]}"
        for peer in "${order[@]}"; do
            op=$CANDIDATE
            if [[ $peer == before ]]; then op=$BEFORE; fi
            wire --operator "$op" --client-cpu "$cc" --broker-cpu "$bc" --phase "$phase" \
                --rounds 12 --output "$W/wire/$phase-$block-$peer"
        done
    done
done
for phase in 0 1 2; do
    modes=(control candidate)
    if [[ $phase == 1 ]]; then modes=(candidate control); fi
    for mode in "${modes[@]}"; do
        op=$BEFORE
        if [[ $mode == candidate ]]; then op=$CANDIDATE; fi
        python3 -B "$D/../rf1-release-profile-20261204/fresh.py" --kafka "$KAFKA_DIST" \
            --before "$BEFORE" --candidate "$op" --output "$W/fresh/$phase-$mode/fresh" \
            --broker-cpu "$broker0" --client-cpu "$client0" --order-phase "$phase"
    done
done
for phase in 0 1; do
    bc=$broker1; cc=$client1
    if [[ $phase == 1 ]]; then bc=$broker0; cc=$client0; fi
    python3 -B "$fixed/measure.py" --results "$FIXED_SEED" --kafka "$KAFKA_DIST" --build "$READERS" \
        --mode compare --operator "$BEFORE" --candidate "$CANDIDATE" --phase "$phase" \
        --broker-cpu "$bc" --client-cpu "$cc" --rounds 16 --warmups 2 --output "$W/fixed-$phase"
done
export W BEFORE CANDIDATE SHORT_SEED
bash "$D/stages.sh"
for phase in 0 1; do
    bc=$broker1; cc=$client1
    if [[ $phase == 1 ]]; then bc=$broker0; cc=$client0; fi
    python3 -B "$fixed/measure.py" --results "$FIXED_SEED" --kafka "$KAFKA_DIST" --build "$READERS" \
        --mode compare --operator "$BEFORE" --candidate "$CANDIDATE" --phase "$phase" \
        --broker-cpu "$bc" --client-cpu "$cc" --rounds 32 --warmups 4 --repeat-control batched-mib \
        --output "$W/repeat-$phase"
done
export W READERS FIXED_SEED CANDIDATE KAFKA_DIST
bash "$D/queue.sh"
python3 -B "$D/report.py" "$W" >"$W/summary.json"
