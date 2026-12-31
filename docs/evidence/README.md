# Evidence

This directory holds the write-ups for performance, conformance and release
studies, plus the captures that tests, CI and the documented replay commands
read.

The other raw data (binary journals, socket captures, per-run logs and build
trees: 124,944 files, 3.6 GB) was removed from the working tree. It remains in
Git history at commit
[`9dfa2768`](https://github.com/mingley/partitionline/tree/9dfa2768e2063c2c152d77c4757aded0a02bb4de/docs/evidence).
A write-up may link to a file that is only there. To restore one study:

```sh
git fetch --depth 1 origin 9dfa2768e2063c2c152d77c4757aded0a02bb4de # shallow clones only
git checkout 9dfa2768e2063c2c152d77c4757aded0a02bb4de -- docs/evidence/perf/<study>
```

For a new study, commit the write-up, the summary data it quotes and the replay
script. Keep raw journals, captures and build trees out of the repository.
