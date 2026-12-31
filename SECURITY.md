# Security policy

**Report vulnerabilities privately** through
[GitHub Security Advisories](https://github.com/mingley/partitionline/security/advisories/new).
Please do not open a public issue.

Fixes go into the latest release on [crates.io](https://crates.io/crates/partitionline).
Older versions may not get them.

| In scope | Out of scope |
|---|---|
| Crashes or memory problems from malformed broker data | Broker access control settings |
| Leaked credentials | How your application stores its secrets |
| Vulnerable dependencies in the default features | The experimental broker on a public network |

How the client handles security is described in [docs/security.md](docs/security.md).
