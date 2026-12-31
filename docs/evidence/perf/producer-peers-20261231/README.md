# Producer throughput against Java and librdkafka

Partitionline had the highest median in all five setups, and was the fastest
client in every one of the 45 counted rounds. The LZ4 lead over Java is small
enough that another run on the same day showed a tie.

Median records per second, with the range over nine rounds:

| Setup | Partitionline | Java 4.3.1 | librdkafka 2.15.0 |
|---|---:|---:|---:|
| Plaintext | 1,971,210 (1.74M to 2.06M) | 1,625,449 (1.34M to 1.68M) | 1,258,710 (1.06M to 1.46M) |
| LZ4 | 1,324,301 (1.27M to 1.53M) | 1,179,570 (1.05M to 1.32M) | 944,036 (0.83M to 1.14M) |
| Idempotent | 1,539,235 (1.35M to 1.82M) | 1,312,139 (1.08M to 1.54M) | 1,017,786 (0.67M to 1.24M) |
| TLS | 1,807,491 (1.43M to 1.87M) | 1,575,664 (1.35M to 1.67M) | 951,105 (0.85M to 1.19M) |
| SCRAM-SHA-256 | 1,899,783 (1.74M to 2.00M) | 1,606,606 (1.28M to 1.73M) | 1,044,892 (0.92M to 1.18M) |

Median of the per-round speed ratios, with a 95% bootstrap interval:

| Setup | Against Java | Against librdkafka |
|---|---:|---:|
| Plaintext | 1.22 (1.18 to 1.26) | 1.54 (1.35 to 1.77) |
| LZ4 | 1.14 (1.05 to 1.17) | 1.38 (1.31 to 1.59) |
| Idempotent | 1.25 (1.11 to 1.35) | 1.67 (1.56 to 1.83) |
| TLS | 1.13 (1.06 to 1.17) | 1.65 (1.59 to 2.04) |
| SCRAM-SHA-256 | 1.21 (1.15 to 1.30) | 1.75 (1.67 to 2.04) |

Median client CPU seconds per process, including startup and warm-up:

| Setup | Partitionline | Java | librdkafka |
|---|---:|---:|---:|
| Plaintext | 5.87 | 10.17 | 7.58 |
| LZ4 | 9.00 | 12.98 | 11.21 |
| Idempotent | 7.21 | 13.30 | 9.21 |
| TLS | 6.58 | 15.30 | 12.34 |
| SCRAM-SHA-256 | 6.05 | 10.82 | 9.15 |

## Method

- Each run sends 1 million warm-up records and then 5 million timed ones to a
  new topic with six partitions.
- Records have 100 bytes of random data and a 16-byte key.
- Every client uses one connection, five requests in flight, 1 MB batches, a
  5 ms linger and a 32 MiB buffer. `acks=1`, except `acks=all` for idempotent.
- The client order is shuffled in each round. The first round is thrown away.
- A run fails unless the acknowledged count is right and the topic's end offsets
  equal the warm-up plus timed records.
- TLS checks the broker's certificate. SCRAM runs without TLS.

## Limits

- Client and broker shared one virtual machine with 4 cores of an Intel Xeon at
  2.80 GHz and 15 GB of memory. The broker was busy too, so this is not the
  most any client can do.
- Random data hardly compresses, so the LZ4 row shows the cost of trying, not
  the benefit of smaller batches.
- A separate five-round run of the same code earlier that day measured LZ4 at
  1.82M records per second against 1.83M for Java.
- One topic, one record size and one broker. Latency was not measured.

## Versions

| Part | Version |
|---|---|
| Partitionline | `d854cacc6`, Rust 1.100.1, release build |
| Broker | Apache Kafka 4.4.0, one node, 2 GB heap |
| Java client | kafka-clients 4.3.1, OpenJDK 21.0.13.1 |
| librdkafka | 2.15.0 |

## Repeat it

1. Unpack Apache Kafka 4.4.0, and build `bench_produce` with
   `cargo build --release --example bench_produce`.
2. Build the [librdkafka](../../../../benchmarks/peers/librdkafka) test program.
3. Copy `benchmarks/` and `scripts/` to a scratch folder and apply
   [java-peer.patch](java-peer.patch) there. It adds TLS and SCRAM to the Java
   test program and accepts JDK 21.0.13.1. Then build it with
   `benchmarks/peers/java/build.py`.
4. Run the driver on an otherwise idle machine. It starts and stops its own
   broker and takes about half an hour.

```sh
python3 docs/evidence/perf/producer-peers-20261231/run.py \
  --kafka <kafka folder> --partitionline <bench_produce> \
  --librdkafka <c-peer> --java <java build folder> --java-repo <scratch folder> \
  --count 5000000 --warmup 1000000 --rounds 9 \
  --out summary.json --raw <folder for raw output>
```

[Every round](summary.json) · [Driver](run.py)
