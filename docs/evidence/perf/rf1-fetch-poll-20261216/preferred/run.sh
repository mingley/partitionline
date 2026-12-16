#!/usr/bin/env bash
set -euo pipefail
cd "$1"
taskset -c "$2" ./runner --exact consumer::measure_preferred_snapshots --nocapture --test-threads=1 > profile.log
echo 'mode,pair,build,item_bytes,polls,max_poll_ns,wake_ns,total_ns' > profile.csv
sed -n 's/.*ROW,//p' profile.log >> profile.csv
test "$(wc -l < profile.csv)" -eq 57
