#!/usr/bin/env bash
# Run all collectors in the foreground. Some collectors write raw results while
# the broker is still serving. Only their process exit ends a measurement.
set -eu
if (( $# != 9 )); then
    echo "usage: bash run.sh KAFKA_DIST PREVIOUS_OPERATOR CANDIDATE_OPERATOR HISTORICAL_OPERATOR READERS HISTORIES OUTPUT BROKER_CPU CLIENT_CPU" >&2
    exit 2
fi
kafka=$1
previous=$2
candidate=$3
historical=$4
readers=$5
histories=$6
output=$7
broker_cpu=$8
client_cpu=$9
here=$(cd "$(dirname "$0")" && pwd)
study="$here/../rf1-release-profile-20261204"
mkdir "$output"
common=(--kafka "$kafka" --reader "$readers/bin/candidate" --results "$histories" --broker-cpu "$broker_cpu" --client-cpu "$client_cpu")
replay() {
    local left=$1 right=$2 prefix=$3
    python3 "$study/replay.py" "${common[@]}" --operator "$left" --candidate "$right" --output "$output/${prefix}matrix"
    python3 "$study/replay.py" "${common[@]}" --operator "$left" --candidate "$right" --output "$output/${prefix}external" \
        --external-build "$readers" --readers java native
}
replay "$previous" "$candidate" ""
python3 "$study/fresh.py" --kafka "$kafka" --before "$previous" --candidate "$candidate" \
    --output "$output/fresh" --broker-cpu "$broker_cpu" --client-cpu "$client_cpu"
replay "$candidate" "$previous" reverse-
for profile in short multipart; do
    blocks=8
    if [[ $profile == multipart ]]; then blocks=4; fi
    python3 "$here/../rf1-fetch-readback-20261203/compare.py" "$kafka" "$historical" "$previous" "$candidate" "$output/$profile" \
        --broker-cpu "$broker_cpu" --client-cpu "$client_cpu" --profile "$profile" --blocks "$blocks"
done
python3 "$here/../client-fetch-pages-20261203/run.py" "$kafka" "$readers" "$candidate" "$output/client" \
    --warmups 10 --rounds 30 --broker-cpu "$broker_cpu" --client-cpu "$client_cpu"
python3 "$here/report.py" --tail-cases "$output" > "$output/tail-cases.txt"
cases=()
while IFS= read -r value; do cases+=(--case "$value"); done < "$output/tail-cases.txt"
python3 "$study/tails.py" --kafka "$kafka" --before "$previous" --candidate "$candidate" --build "$readers" --results "$histories" \
    --output "$output/tails" --broker-cpu "$broker_cpu" --client-cpu "$client_cpu" --rounds-per-phase 300 "${cases[@]}"
mkdir "$output/evidence"
python3 "$here/report.py" --capture "$output" --directory "$output/evidence" > "$output/evidence/summary.json"
