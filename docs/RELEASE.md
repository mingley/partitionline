# Releases

What is published, how versions are chosen, and how to publish one. What
changed in each version is in the [changelog](../CHANGELOG.md).

| Crate | Where to get it |
|---|---|
| `partitionline` | [crates.io](https://crates.io/crates/partitionline) |
| `partitionline-broker` | This repository |
| `partitionline-schema` | This repository |

## Version numbers

While the client is 0.x, a breaking change raises the minor version and a fix
raises the patch version. Raising the minimum Rust version (now 1.99) also
raises the minor version. See [API stability](api-stability.md).

## Prepare

1. Set the version in `Cargo.toml` and `Cargo.lock`.
2. Give the changelog a dated section for that version. List breaking changes
   first.
3. Update the version in the install snippets: `README.md`, `docs/guide.md`,
   `docs/compression.md` and `docs/migrate-from-rdkafka.md`.
4. Check the package:

   ```sh
   bash scripts/ci-crate-consumer.sh
   bash scripts/ci-publish-ready.sh
   bash scripts/rehearse-partial-release.sh --self-test
   ```

5. Push to `main` and wait for `ci` to pass **on that exact commit**.

If you re-run only the failed jobs, the release check may not find the evidence
it needs. Start a new CI run instead.

## Publish

```sh
DRY_RUN=1 bash scripts/owner-cut-release.sh    # rehearse
bash scripts/owner-cut-release.sh              # publish
```

With a crates.io token on your machine, this publishes from there. Without one,
it pushes the tag `vX.Y.Z`, and the `release.yml` workflow publishes. That
workflow needs
[trusted publishing](https://crates.io/docs/trusted-publishing) set up on
crates.io, or a `CARGO_REGISTRY_TOKEN` secret.

Only the client is published. **A published version cannot be replaced,** only
yanked.

## Confirm

```sh
bash scripts/day1-after-publish.sh
```

This checks that crates.io serves the new version, that a new project can use
it, and that the tag and GitHub release exist. If a step failed, run it again.
A version that is already published is skipped.
