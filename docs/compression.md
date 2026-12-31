# Compression

Set the codec with `ProducerConfig::compression`. Consumers detect it from each
batch.

| Codec | Library | On by default |
|---|---|---|
| gzip | `flate2` with zlib-rs, or miniz_oxide | yes |
| Snappy | `snap` | yes |
| LZ4 | `lz4_flex` | yes |
| zstd | `zstd-rs` | no, enable `zstd` |

All four are tested in both directions against the Java client and librdkafka.
Decompressed record batches are limited to 64 MiB.

## Gzip backends

| | zlib-rs (default) | miniz_oxide |
|---|---|---|
| Enable with | nothing | `default-features = false` |
| Speed | Faster in most cases | Slower |
| `unsafe` code | Yes, for SIMD | Only in the CRC-32 checksum |

```toml
partitionline = { version = "0.2", default-features = false }
```

Both write standard gzip at level 6 and read each other's output. Compared with
miniz_oxide, zlib-rs changed throughput by:

| Records | Apple M4 Pro | Xeon Platinum 8573C |
|---|---:|---:|
| Compress 1 KB JSON, 16 KB / 256 KB batch | +29% / +68% | +56% / +60% |
| Decompress 1 KB JSON, 16 KB / 256 KB batch | +15% / +25% | +22% / +53% |
| Compress random bytes | +6% | +40% |
| Decompress random bytes | −11.5% | +10% |

`flate2` uses one backend for the whole build. If another crate in your
application turns on a C zlib feature, Partitionline uses that too.

## Zstd

```toml
partitionline = { version = "0.2", features = ["zstd"] }
```

Choose a level from 1 to 19 with `ProducerConfig::zstd_level`. The default is 3.

| Limit | Value |
|---|---|
| Records before compression | 64 MiB per batch |
| Decompression window | 64 MiB |
| Frames per batch | 1,024 |
| Dictionaries | Not supported |
| Oldest broker | One that accepts Produce version 7 (Kafka 2.1) |
