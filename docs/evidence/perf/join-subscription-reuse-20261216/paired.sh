set -eu
for cell in '9 1 257 3' '9 2 257 3' '9 3 257 3' '3 2 257 3' '9 2 2049 3'; do
  for pair in 1 2 3 4; do
    if ((pair%2==1)); then bins='old new'; else bins='new old';fi
    for tag in $bins; do bash probe-run.sh "$tag" $cell "$pair"; done
  done
done
