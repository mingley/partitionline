#!/usr/bin/env bash
# Run the historical pin before measuring either comparison build.
set -euo pipefail
if (( $# != 10 )); then
    echo "usage: bash run.sh KAFKA_DIST HISTORIC_OPERATOR PREVIOUS_OPERATOR CANDIDATE_OPERATOR READERS OUTPUT BROKER_CPU0 CLIENT_CPU0 BROKER_CPU1 CLIENT_CPU1" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
kafka=$1
historic=$2
previous=$3
candidate=$4
readers=$5
out=$6
broker_cpu=("$7" "${9}")
client_cpu=("$8" "${10}")
mkdir "$out"
python3 "$here/prepare.py" --kafka "$kafka" --operator "$previous" --output "$out/seed" --broker-cpu "${broker_cpu[0]}" --client-cpu "${client_cpu[0]}"
common=(--kafka "$kafka" --results "$out/seed" --build "$readers")
for collector in measure restart; do
    for phase in 0 1; do
        name=pin
        rounds=18
        warmups=6
        if [[ $collector == restart ]]; then name=restart-pin; rounds=12; warmups=3; fi
        python3 "$here/$collector.py" "${common[@]}" --mode pin --phase "$phase" \
            --broker-cpu "${broker_cpu[phase]}" --client-cpu "${client_cpu[phase]}" \
            --rounds "$rounds" --warmups "$warmups" --operator "$historic" --output "$out/$name-$phase"
    done
done
python3 "$here/report.py" "$out" --pins >"$out/pins.json"
sha256sum "$out/pins.json" >"$out/pins.sha256"
for peer in before candidate; do
    binary=$previous
    if [[ $peer == candidate ]]; then binary=$candidate; fi
    python3 "$here/recovery_checks.py" "${common[@]}" --operator "$binary" --broker-cpu "${broker_cpu[0]}" \
        --client-cpu "${client_cpu[0]}" --output "$out/checks-$peer"
done
for phase in 0 1; do
    profile=(--mode compare --phase "$phase" --broker-cpu "${broker_cpu[phase]}" --client-cpu "${client_cpu[phase]}" --operator "$previous" --candidate "$candidate")
    python3 "$here/measure.py" "${common[@]}" "${profile[@]}" --rounds 36 --warmups 6 --output "$out/comparison-$phase"
    python3 "$here/restart.py" "${common[@]}" "${profile[@]}" --rounds 12 --warmups 1 --output "$out/restart-$phase"
done
python3 "$here/report.py" "$out" >"$out/summary.json"
python3 "$here/../rf1-release-profile-20261204/fresh.py" --kafka "$kafka" --before "$previous" --candidate "$candidate" \
    --broker-cpu "${broker_cpu[0]}" --client-cpu "${client_cpu[0]}" --output "$out/fresh"
python3 "$here/report.py" "$out" --fresh >"$out/fresh.json"
for phase in 0 1; do
    python3 "$here/wire_control.py" --results "$out/seed" --kafka "$kafka" --operator "$candidate" --phase "$phase" \
        --broker-cpu "${broker_cpu[phase]}" --client-cpu "${client_cpu[phase]}" --rounds 24 --warmups 4 --output "$out/wire-$phase"
done
python3 "$here/report.py" "$out" --wire >"$out/wire.json"
for phase in 0 1; do
    python3 "$here/measure.py" "${common[@]}" --mode compare --repeat-control --operator "$previous" --candidate "$candidate" \
        --broker-cpu "${broker_cpu[phase]}" --client-cpu "${client_cpu[phase]}" --phase "$phase" --rounds 100 --warmups 8 --output "$out/repeat-$phase"
done
python3 "$here/report.py" "$out" --repeat >"$out/repeat.json"
