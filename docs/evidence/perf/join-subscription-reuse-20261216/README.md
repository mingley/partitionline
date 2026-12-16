# Classic JoinGroup subscription allocations

With two assignors and 257 owned partitions, the public Rust group client
and its loopback test harness requested **7,054 fewer bytes in 24 fewer
malloc calls** over one join and three forced rebalances. Each of the four
paired runs produced that result. The [client change](https://github.com/mingley/partitionline/commit/a76af88c916fc1df459140b03c21bfc0b59c5f03) borrows
the configured names and a single serialized subscription for all assignors
through the member ID retry. The wire still carries every assignor entry.
The encoder, group generation, rack and owned partitions are unchanged.

| JoinGroup | Assignors | Partitions | JoinGroup requests per process | Fewer malloc calls | Fewer bytes requested |
| --- | ---: | ---: | ---: | ---: | ---: |
| v9 | 1 | 257 | 5 | 16 | 3,517 |
| v9 | 2 | 257 | 5 | 24 | 7,054 |
| v9 | 3 | 257 | 5 | 32 | 10,623 |
| v3 | 2 | 257 | 4 | 24 | 7,054 |
| v9 | 2 | 2,049 | 5 | 24 | 50,062 |

The table gives median paired reductions across four alternating pairs
per row. On the largest input the per-process reductions ranged from
19 to 34 calls and 50,017 to 50,152 bytes. In every pair that input had
six fewer requests for 8,229 bytes, exactly one subscription per assignor
for each of the three rebalances. Other allocation sizes varied in two
pairs. [Per-process counts, body hashes and residuals](summary.json)

The [public probe](join_probe.rs) calls `ConsumerGroup::join_with_assignors`,
then `enforce_rebalance` and `poll` three times before `leave`. It advertises
a prefix of range, roundrobin and cooperative-sticky. JoinGroup v9 also
exercises MEMBER_ID_REQUIRED on the initial join. All 192 JoinGroup bodies
across 40 processes matched their controls byte for byte within each row.
The probe checks every decoded subscription and the verifier independently
reconstructs the complete protocols array for each body, including the
expected generation, rack and owned partitions.

Rust 1.100.1 on Linux x86-64 used the unoptimized test profile with default
features, debug info disabled, offline locked dependencies and a current-thread
Tokio runtime. Each measurement ran on CPU 0. Other host activity was
uncontrolled. The [linker wrapper](counts.c) counts direct calls to malloc
linked through the test executable. It includes the mock broker, runtime and
verification code and excludes calloc, realloc and internal shared-library
allocations. These are requested bytes. The experiment does not measure RSS,
elapsed-time improvements, real broker behavior, Java performance or the 2×
peer target. [Tool versions, executable hashes and focused tests](checks.txt)

Verify the retained [captures](receipts.tar.gz) from this directory.

```bash
probe=$PWD
work=$(mktemp -d)
tar -xzf receipts.tar.gz -C "$work"
(cd "$work" && python3 -B "$probe/verify.py" > checked.json)
cmp "$work/checked.json" summary.json
```

To collect a fresh campaign, run `bash /absolute/path/to/replay.sh` from
the repository root. The script extracts a private copy of
`1bb04b878a91dd68c4a0e036a8061c1067a21cb3`. The candidate uses only the new version of `src/group.rs` from
`a76af88c916fc1df459140b03c21bfc0b59c5f03`. The later cold-coordinator
retry change is outside this allocation comparison. Replay requires cached dependencies,
CPUs 0 and 1, Python 3, a C compiler and a linker supporting `--wrap`.
