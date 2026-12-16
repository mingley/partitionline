set -eu
exe=$1
export VERSION=$2 N=$3 P=$4 REJOIN=$5
tag=$exe-$VERSION-$N-$P-$REJOIN-$6
export JOIN_WIRE="$PWD/$tag.wire"
: > "$JOIN_WIRE"
taskset -c 0 "./$exe" --nocapture --exact public_join_and_repeat >"$tag.log" 2>"$tag.malloc" || { tail -10 "$tag.log"; head -14 "$tag.malloc" |cut -c1-180;exit 1; }
tail -8 "$tag.log"
head -1 "$tag.malloc"
