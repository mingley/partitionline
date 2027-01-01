# Broker against Apache Kafka 4.4.0

With a disk sync before every acknowledgment on both sides, the broker writes
1.4 to 6.5 times as fast as Kafka. With neither side waiting for the disk, it
writes small batches 1.6 to 3.0 times as fast, and is level or behind on large
ones. Reads alone are level, within about 5% either way.

Records per second: the median, with the range over five rounds. The two
send-and-wait rows count single acknowledged records.

- `before`: this broker at 8bbc7917. It always syncs first.
- `after`: this broker at eeda7ea0, default settings. It syncs first.
- `kafka-sync`: Kafka with `flush.messages=1`, so it syncs first too.
- `after-os`: eeda7ea0 with `--sync os`. It does not wait for the disk.
- `kafka`: Kafka with stock settings. It does not wait for the disk.

| Workload | before | after | kafka-sync | after-os | kafka |
|---|---:|---:|---:|---:|---:|
| produce bulk 100B | 1.72M (1.64M to 1.76M) | 1.75M (1.67M to 1.77M) | 1.25M (1.05M to 1.30M) | 1.76M (1.53M to 1.79M) | 1.75M (1.66M to 1.78M) |
| fetch bulk 100B | 5.31M (4.74M to 5.86M) | 5.33M (4.92M to 5.68M) | 5.37M (5.30M to 5.74M) | 5.62M (5.12M to 5.85M) | 5.62M (4.71M to 5.73M) |
| fetch bulk x4 clients | 9.90M (8.93M to 10.47M) | 11.70M (10.51M to 12.38M) | 12.03M (11.24M to 12.61M) | 12.15M (11.24M to 13.04M) | 12.30M (11.85M to 13.10M) |
| fetch bulk x4 + 8 writers | 9.41M (8.82M to 10.06M) | 10.57M (10.10M to 11.39M) | 8.06M (7.57M to 8.64M) | 9.30M (8.23M to 10.40M) | 8.12M (7.33M to 8.45M) |
| produce bulk 1KB | 342K (282K to 348K) | 578K (541K to 608K) | 194K (172K to 209K) | 508K (465K to 520K) | 628K (576K to 702K) |
| produce 4 clients 16KB batches | 321K (281K to 337K) | 744K (675K to 794K) | 129K (108K to 132K) | 2.09M (2.06M to 2.13M) | 1.28M (1.13M to 1.29M) |
| produce 10-record batches | 33.3K (28.1K to 36.7K) | 63.4K (56.8K to 68.0K) | 9.7K (9.0K to 10.6K) | 282K (274K to 297K) | 92.9K (83.9K to 103K) |
| fetch 10-record batches | 2.32M (2.28M to 2.51M) | 2.47M (2.20M to 2.73M) | 2.59M (2.41M to 2.67M) | 2.60M (2.34M to 2.73M) | 2.54M (2.41M to 2.76M) |
| send-and-wait 1 client | 3.0K (2.4K to 3.8K) | 3.8K (3.3K to 4.6K) | 2.7K (2.5K to 3.1K) | 8.4K (8.1K to 8.6K) | 7.8K (4.7K to 8.1K) |
| send-and-wait 16 clients | 14.0K (12.2K to 15.1K) | 21.8K (16.4K to 27.4K) | 14.2K (13.1K to 14.8K) | 56.9K (54.3K to 62.1K) | 38.1K (37.0K to 48.1K) |

Median acknowledgment time in microseconds, 50th / 99th percentile:

| Workload | before | after | kafka-sync | after-os | kafka |
|---|---:|---:|---:|---:|---:|
| 1 client | 289 / 906 | 237 / 619 | 322 / 975 | 111 / 173 | 118 / 285 |
| 16 clients | 1078 / 2352 | 702 / 1548 | 990 / 3076 | 260 / 680 | 365 / 1258 |
| 8 writers beside 4 readers | 640 / 12092 | 509 / 8066 | 590 / 5891 | 190 / 7221 | 226 / 5380 |

Median broker CPU seconds per workload:

| Workload | before | after | kafka-sync | after-os | kafka |
|---|---:|---:|---:|---:|---:|
| produce bulk 100B | 0.88 | 0.67 | 1.23 | 0.49 | 0.79 |
| fetch bulk 100B | 0.34 | 0.23 | 0.23 | 0.23 | 0.21 |
| fetch bulk x4 clients | 1.36 | 0.84 | 0.65 | 0.88 | 0.63 |
| fetch bulk x4 + 8 writers | 3.82 | 2.74 | 4.71 | 1.88 | 2.60 |
| produce bulk 1KB | 1.22 | 0.78 | 1.28 | 0.55 | 0.78 |
| produce 4 clients 16KB batches | 5.52 | 2.50 | 16.43 | 1.09 | 2.08 |
| produce 10-record batches | 6.10 | 3.67 | 12.43 | 1.17 | 2.59 |
| fetch 10-record batches | 0.05 | 0.04 | 0.02 | 0.03 | 0.02 |
| send-and-wait 1 client | 0.94 | 0.72 | 1.04 | 0.41 | 0.49 |
| send-and-wait 16 clients | 2.23 | 1.60 | 3.63 | 0.72 | 1.35 |

## Where Kafka leads

- 1 KB bulk writes without a sync: 628,000 against 508,000 records per second.
  Two later runs, one with three times the records, had the two within 3%.
- Four readers at once: 1 to 3% faster, with 20 to 30% less CPU. Kafka
  sends file pages without copying them, and we copy and checksum each one.
- The slowest 1% of writes while four readers run.

## Method

- `bench.py` starts one fresh broker at a time, runs every workload once at 30%
  size to warm it up, then measures each on a new topic with six partitions.
  The broker order is shuffled in each round.
- The clients are this repository's `bench_produce`, `bench_fetch` and
  `bench_latency` at 8bbc7917, the same for every broker. Records are 100 bytes
  of random data unless the name says 1 KB.
- Kafka had a 2 GB heap and default thread counts.
- `bench_produce` fails unless every record is acknowledged, and `bench_fetch`
  fails unless it reads exactly the records written.
- `crash.py` kills the broker with SIGKILL while three clients write, restarts
  it and compares stored with acknowledged records. Ten rounds, five in each
  sync mode, lost none. It does not test a power loss.

## Limits

- One 4-core Intel Xeon virtual machine at 2.10 GHz ran the broker and the
  clients. The bulk rows near 1.75M records per second are the client's limit.
- Its disk finishes a small `fdatasync` in about 70 µs. On a slower disk the
  synced numbers fall and sharing syncs matters more.
- Kafka is not usually run with `flush.messages=1`. It relies on replicas
  instead, which this broker does not have.
- The checksum gain is largest on CPUs with AVX-512.

## Run it again

```sh
cargo build --release --example bench_produce --example bench_fetch --example bench_latency
cargo build --release --manifest-path partitionline-broker/Cargo.toml --bin operator
OPERATOR=partitionline-broker/target/release/operator
mkdir -p /tmp/bench

python3 docs/evidence/perf/broker-kafka-20270101/bench.py \
  after=$OPERATOR kafka-sync after-os=$OPERATOR,--sync,os kafka \
  --kafka /path/to/kafka_2.13-4.4.0 --client target/release/examples \
  --rounds 5 --seed 7 --out results.json

python3 docs/evidence/perf/broker-kafka-20270101/crash.py \
  $OPERATOR target/release/examples/bench_produce 5 --sync os
```
