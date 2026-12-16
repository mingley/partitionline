set -eu
source ./env
tag="$1"
taskset -c 0,1 cargo rustc --offline --locked --test join_probe --profile test --message-format=json -- -C link-arg="$PWD/counts.o" -C link-arg=-Wl,--wrap=malloc >"$tag.json"
exe=$(python3 - "$tag.json" <<'PY'
import sys,json
for line in open(sys.argv[1]):
    d=json.loads(line)
    if d.get('executable'): print(d['executable'])
PY
)
cp "$exe" "$tag"
