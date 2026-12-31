# partitionline-schema

Read schemas from a Confluent-compatible Schema Registry, and wrap Kafka
messages in its wire format. It works with
[`partitionline`](https://crates.io/crates/partitionline) or any other client.

**You bring the serializer.** This crate handles the framing, lookups and
limits. It does not include Avro, Protobuf or JSON Schema libraries.

## Frame a message

```rust
use partitionline_schema::{decode, encode};

let framed = encode(42, b"payload");
let message = decode(&framed).unwrap();
assert_eq!(message.schema_id, 42);
assert_eq!(message.payload, b"payload");
```

## Look up a schema

```rust,ignore
use partitionline_schema::registry::{RegistryClient, RegistryClientConfig};

let client = RegistryClient::new(RegistryClientConfig::new("https://registry.example"))?;
let schema = client.get_schema_by_id(42).await?;
```

Lookups are read only. The client cannot register or change schemas.

## Features

| Feature | Default | Adds |
|---|---|---|
| `registry` | on | The Schema Registry client, using rustls |
| `avro` | off | `avro::Adapter` for your Avro library |
| `json-schema` | off | `json_schema::Adapter` for your JSON Schema validator |

Protobuf framing, `protobuf::Adapter` and the basic wire format are always
available. With default features off, the crate has no dependencies.

## Registry client

| | Default |
|---|---|
| Authentication | None. Basic and bearer are available. |
| Schemas in the cache | 256, up to 8 MiB |
| A schema ID or fixed version is cached for | 5 minutes |
| `latest` is cached for | 5 seconds |
| A missing schema is cached for | 1 second |
| Requests at once | 16 different schemas |

- Clones share one cache. Two lookups of the same schema share one request.
- `Retry-After` in seconds is honored on HTTP 429.
- `fetch_references` follows one level of references.
- Secrets do not appear in `Debug` output or errors.

## Adapters

An adapter connects your codec to the framing. It rejects unknown schema IDs
and oversized messages before your codec runs.

| Format | You supply | Default limits |
|---|---|---|
| Protobuf | Codec, schema ID and message path | 1 MiB per message, 32 indexes |
| Avro | Codec, writer and reader schemas, references | 1 MiB per message, 2 MiB of schemas, 64 references |
| JSON Schema | Validator, schemas, references. Draft 2020-12 only. | 1 MiB per message, 2 MiB of schemas, 64 references |

Your codec must still limit its own memory and recursion.

## Tested against

Confluent's Java serializers, Google `protoc`, Apache Avro for Python, Java and
Rust, Python `jsonschema`, and a live Redpanda registry over HTTP and HTTPS.

## License

MIT or Apache-2.0, at your choice.
