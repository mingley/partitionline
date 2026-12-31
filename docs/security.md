# Security

**Use TLS on any network you do not control.** Without it, anyone on the path
can read and change your data.

To report a vulnerability, use a
[private security advisory](https://github.com/mingley/partitionline/security/advisories/new),
not a public issue.

## Authentication

| Method | Use | Notes |
|---|---|---|
| Mutual TLS | `TlsConfig::client_identity` | Certificate and key in PEM |
| SCRAM-SHA-256, SCRAM-SHA-512 | `Sasl::scram_sha256`, `Sasl::scram_sha512` | Good default for passwords |
| OIDC | `Sasl::oidc` | OAuth client credentials |
| PLAIN | `Sasl::plain` | Sends the password as is. Use only with TLS. |
| Unsigned OAUTHBEARER | `Sasl::oauthbearer` | Testing only |
| Kerberos (GSSAPI) | Not supported | |

TLS uses `rustls` with `ring`, not OpenSSL. It trusts Mozilla's root
certificates unless you give your own with `TlsConfig::ca_pem`.

## Token refresh

Connections with the same OIDC settings share one token. A new connection reuses
it while it is valid, and fetches another when it is not.

To refresh a token before it expires, create an `OidcTokenManager` and keep it
for as long as you need it.

- Server errors and timeouts are tried up to three times within the request
  timeout. A 4xx response fails at once.
- The shared cache holds 64 configurations. When all are in use, a new one
  returns `Error::QueueFull`.

## Session lifetime

A broker can limit how long a SASL session lasts
(`connections.max.reauth.ms`). The client tracks that limit and refuses to send
on a session that has ended. The producer, consumer and groups **do not renew
sessions on a timer**. See [Token lifecycle](auth-refresh.md) for the exact
rules.

## Secrets in logs

Passwords, tokens, client secrets and private keys do not appear in `Debug`
output, errors, metrics or `tracing` fields.

- Authentication errors keep the broker's code but drop its message, so a
  hostile broker cannot echo a password into your logs.
- Token endpoint errors show the HTTP status, never the response body.
- A token URL with a username and password in it is rejected.
- Topic names do appear in logs and metrics. Keep secrets out of them.

## What the client assumes

| Part | Assumption |
|---|---|
| Your application | Trusted, including the configuration it passes |
| The network | Not trusted. TLS protects it. |
| The broker | May send malformed data. The client checks lengths before it reads and must not crash. |
| Access control | Enforced by the broker, not the client |

## Memory safety

The client forbids `unsafe` code. Some dependencies use it, including `ring` and
the default gzip library. To avoid it in gzip decompression, turn off default
features. See [Compression](compression.md#gzip-backends).

## How it is checked

- Dependencies are scanned with `cargo audit` and `cargo deny`.
- Decoders are fuzzed on every change.
- A live Kafka broker checks TLS, PLAIN, SCRAM and OAUTHBEARER in CI.
- Tests search `Debug` output, errors and traces for leaked secrets.
