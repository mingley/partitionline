# Broker against Apache Kafka 4.4.0

With a disk sync before every acknowledgment on both sides, the broker writes
1.4 to 5.9 times as fast as Kafka. With neither side waiting for the disk, it
writes small batches 1.8 to 2.7 times as fast, and is level or behind on large
ones. Reads alone are level, within about 5% either way.

Records per second: the median, with the range over five rounds. The two
send-and-wait rows count single acknowledged records.

- `before`: this broker at 8bbc7917. It always syncs first.
- `after`: this broker at cafa4279, default settings. It syncs first.
- `kafka-sync`: Kafka with `flush.messages=1`, so it syncs first too.
- `after-os`: cafa4279 with `--sync os`. It does not wait for the disk.
- `kafka`: Kafka with stock settings. It does not wait for the disk.

| Workload | before | after | kafka-sync | after-os | kafka |
|---|---:|---:|---:|---:|---:|
| produce bulk 100B | 1.71M (1.66M to 1.78M) | 1.75M (1.62M to 1.78M) | 1.27M (1.12M to 1.31M) | 1.78M (1.74M to 1.80M) | 1.78M (1.73M to 1.81M) |
| fetch bulk 100B | 5.32M (5.01M to 5.46M) | 5.31M (5.27M to 5.60M) | 5.55M (4.12M to 5.74M) | 5.68M (5.35M to 5.77M) | 5.60M (5.27M to 5.80M) |
| fetch bulk x4 clients | 10.03M (9.42M to 10.98M) | 11.92M (10.94M to 13.17M) | 12.33M (11.71M to 13.21M) | 12.42M (12.14M to 13.12M) | 12.05M (11.43M to 12.59M) |
| fetch bulk x4 + 8 writers | 9.36M (9.26M to 9.83M) | 9.66M (9.01M to 10.68M) | 7.83M (7.32M to 9.06M) | 8.94M (8.25M to 9.10M) | 8.19M (7.56M to 8.23M) |
| produce bulk 1KB | 366K (333K to 369K) | 596K (552K to 624K) | 198K (143K to 226K) | 496K (489K to 521K) | 697K (639K to 709K) |
| produce 4 clients 16KB batches | 317K (308K to 343K) | 723K (679K to 777K) | 128K (120K to 130K) | 2.12M (1.97M to 2.21M) | 1.20M (1.12M to 1.31M) |
| produce 10-record batches | 36.9K (31.7K to 37.5K) | 60.9K (53.0K to 68.0K) | 10.3K (10.0K to 10.5K) | 288K (272K to 296K) | 106K (72.4K to 108K) |
| fetch 10-record batches | 2.54M (2.37M to 2.62M) | 2.51M (2.08M to 2.69M) | 2.50M (2.40M to 2.59M) | 2.60M (2.50M to 2.84M) | 2.62M (2.26M to 2.65M) |
| send-and-wait 1 client | 3.7K (2.7K to 4.1K) | 3.9K (3.1K to 4.4K) | 2.6K (2.6K to 3.0K) | 8.4K (8.4K to 8.5K) | 7.7K (5.2K to 8.1K) |
| send-and-wait 16 clients | 15.2K (14.5K to 15.4K) | 21.7K (18.6K to 22.2K) | 13.8K (13.1K to 14.3K) | 60.9K (58.2K to 64.3K) | 42.0K (38.7K to 47.1K) |

Median acknowledgment time in microseconds, 50th / 99th percentile:

| Workload | before | after | kafka-sync | after-os | kafka |
|---|---:|---:|---:|---:|---:|
| 1 client | 254 / 759 | 236 / 591 | 335 / 1028 | 110 / 170 | 119 / 280 |
| 16 clients | 1022 / 1882 | 710 / 1383 | 1019 / 2988 | 253 / 586 | 357 / 996 |
| 8 writers beside 4 readers | 605 / 12542 | 507 / 6584 | 608 / 5931 | 160 / 5634 | 232 / 5271 |

Median broker CPU seconds per workload:

| Workload | before | after | kafka-sync | after-os | kafka |
|---|---:|---:|---:|---:|---:|
| produce bulk 100B | 0.89 | 0.66 | 1.20 | 0.46 | 0.76 |
| fetch bulk 100B | 0.34 | 0.22 | 0.23 | 0.19 | 0.20 |
| fetch bulk x4 clients | 1.34 | 0.80 | 0.65 | 0.76 | 0.63 |
| fetch bulk x4 + 8 writers | 3.59 | 2.66 | 5.21 | 1.76 | 2.51 |
| produce bulk 1KB | 1.14 | 0.78 | 1.29 | 0.51 | 0.70 |
| produce 4 clients 16KB batches | 5.48 | 2.55 | 16.32 | 1.06 | 2.26 |
| produce 10-record batches | 5.52 | 3.79 | 12.08 | 1.13 | 2.33 |
| fetch 10-record batches | 0.05 | 0.03 | 0.02 | 0.04 | 0.02 |
| send-and-wait 1 client | 0.78 | 0.72 | 1.10 | 0.40 | 0.47 |
| send-and-wait 16 clients | 2.03 | 1.64 | 3.63 | 0.65 | 1.26 |

## Where Kafka leads

- 1 KB bulk writes without a sync: 697,000 against 496,000 records per second.
  The client causes this. It hands each request to the socket in 8 KB pieces and
  wakes for each, and a broker that reads faster wakes it more often. A trial
  client with 128 KB pieces wrote 831,000 records per second to this broker and
  618,000 to Kafka, as medians of five runs. That client is not released.
- CPU for four readers: 0.76 to 0.80 seconds against 0.63 to 0.65. Kafka sends
  file pages without copying them, and we copy and checksum each one.
- The slowest 1% of writes while four readers run, by 7 to 11%.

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
