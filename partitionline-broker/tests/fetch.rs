//! Independent Apache read goldens and durable bounded ordinary snapshots.
#![allow(clippy::unwrap_used)]
use partitionline_broker::{
    catalog::{Catalog, TopicId},
    fetch,
    metadata::{self, Router},
    partition, produce,
    transport::{self, Transport},
};
use std::{
    error::Error as StdError,
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn scratch(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "partitionline-fetch-{}-{}-{label}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}
fn common() -> metadata::Config {
    metadata::Config::new(0, "127.0.0.1".into(), 19095, "partitionline-fixture".into())
}
fn read(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(128 * 1024).read_to_end(&mut bytes)?;
    Ok(bytes)
}
fn write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    File::create(path)?.write_all(bytes)
}
fn base() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fetch")
}
async fn seed(root: PathBuf, log: bool, multi: bool) -> Result<(), Box<dyn StdError>> {
    tokio::task::spawn_blocking(move || -> Result<(), Box<dyn StdError + Send + Sync>> {
        fs::create_dir(&root)?;
        let (mut catalog, _) =
            Catalog::open(root.join("catalog.journal"), common().catalog_limits)?;
        let mut id = [0; 16];
        id[15] = 2;
        catalog.create("alpha", TopicId::new(id)?, 2)?;
        id[15] = 3;
        catalog.create("__consumer_offsets", TopicId::new(id)?, 1)?;
        if log {
            fs::create_dir(root.join("partitions"))?;
            let config = produce::Config::new(root.join("partitions"));
            let (mut part, _) = partition::Partition::open(
                root.join("partitions/00000000000000000000000000000002-0.journal"),
                0,
                config.journal_limits,
                config.record_limits,
            )?;
            let first = read(&base().join("4.3.1/log-batch-0.bin"))?;
            let second = read(&base().join("4.3.1/log-batch-3.bin"))?;
            if multi {
                let mut both = first;
                both.extend_from_slice(&second);
                part.append(&both)?;
            } else {
                part.append(&first)?;
                part.append(&second)?;
            }
        }
        Ok(())
    })
    .await?
    .map_err(|e| e as Box<dyn StdError>)?;
    Ok(())
}
async fn clean(root: PathBuf) -> Result<(), Box<dyn StdError>> {
    tokio::task::spawn_blocking(move || fs::remove_dir_all(root)).await??;
    Ok(())
}
async fn open(
    root: &Path,
    config: metadata::Config,
    limits: fetch::Limits,
) -> Result<Router, Box<dyn StdError>> {
    Ok(Router::open_with_read_store(
        root.join("catalog.journal"),
        config,
        produce::Config::new(root.join("partitions")),
        limits,
    )
    .await?
    .0)
}
async fn fixture(name: &str) -> Result<Vec<u8>, Box<dyn StdError>> {
    let path = base().join("4.3.1").join(format!("{name}.request.bin"));
    Ok(tokio::task::spawn_blocking(move || read(&path)).await??)
}
fn hex(bytes: &[u8]) -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(char::from(D[usize::from(b >> 4)]));
        out.push(char::from(D[usize::from(b & 15)]));
    }
    out
}
fn header(key: i16, version: i16) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&key.to_be_bytes());
    b.extend_from_slice(&version.to_be_bytes());
    b.extend_from_slice(&77i32.to_be_bytes());
    b.extend_from_slice(&(-1i16).to_be_bytes());
    b
}
fn string(b: &mut Vec<u8>, name: &str) {
    b.extend_from_slice(&(name.len() as i16).to_be_bytes());
    b.extend_from_slice(name.as_bytes());
}
fn list_offsets_request(parts: &[(i32, i64)]) -> Vec<u8> {
    let mut b = header(2, 1);
    b.extend_from_slice(&(-1i32).to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    string(&mut b, "alpha");
    b.extend_from_slice(&(parts.len() as i32).to_be_bytes());
    for &(index, timestamp) in parts {
        b.extend_from_slice(&index.to_be_bytes());
        b.extend_from_slice(&timestamp.to_be_bytes());
    }
    b
}
fn list_offset_results(response: &[u8]) -> Vec<(i32, i16, i64, i64)> {
    let mut at = 4usize;
    let topics = i32::from_be_bytes(response[at..at + 4].try_into().unwrap());
    at += 4;
    let mut out = Vec::new();
    for _ in 0..topics {
        let name = i16::from_be_bytes(response[at..at + 2].try_into().unwrap()) as usize;
        at += 2 + name;
        let parts = i32::from_be_bytes(response[at..at + 4].try_into().unwrap());
        at += 4;
        for _ in 0..parts {
            let index = i32::from_be_bytes(response[at..at + 4].try_into().unwrap());
            at += 4;
            let error = i16::from_be_bytes(response[at..at + 2].try_into().unwrap());
            at += 2;
            let timestamp = i64::from_be_bytes(response[at..at + 8].try_into().unwrap());
            at += 8;
            let offset = i64::from_be_bytes(response[at..at + 8].try_into().unwrap());
            at += 8;
            out.push((index, error, timestamp, offset));
        }
    }
    out
}
fn fetch_request(
    version: i16,
    offset: i64,
    wait: i32,
    min: i32,
    max: i32,
    parts: &[(i32, i32)],
) -> Vec<u8> {
    fetch_blocks(version, offset, wait, min, max, &[("alpha", parts)])
}
fn fetch_blocks(
    version: i16,
    offset: i64,
    wait: i32,
    min: i32,
    max: i32,
    topics: &[(&str, &[(i32, i32)])],
) -> Vec<u8> {
    let mut b = header(1, version);
    for x in [-1, wait, min, max] {
        b.extend_from_slice(&x.to_be_bytes());
    }
    b.push(0);
    b.extend_from_slice(&(topics.len() as i32).to_be_bytes());
    for &(name, parts) in topics {
        string(&mut b, name);
        b.extend_from_slice(&(parts.len() as i32).to_be_bytes());
        for &(index, limit) in parts {
            b.extend_from_slice(&index.to_be_bytes());
            b.extend_from_slice(&offset.to_be_bytes());
            if version >= 5 {
                b.extend_from_slice(&0i64.to_be_bytes());
            }
            b.extend_from_slice(&limit.to_be_bytes());
        }
    }
    b
}
fn fetch_rows(response: &[u8], version: i16) -> Vec<(&str, i32, i16, &[u8])> {
    let mut rows = Vec::new();
    let mut pos = 12;
    let topics = i32::from_be_bytes(response[8..12].try_into().unwrap());
    for _ in 0..topics {
        let len = u16::from_be_bytes(response[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        let name = std::str::from_utf8(&response[pos..pos + len]).unwrap();
        pos += len;
        let parts = i32::from_be_bytes(response[pos..pos + 4].try_into().unwrap());
        pos += 4;
        for _ in 0..parts {
            let index = i32::from_be_bytes(response[pos..pos + 4].try_into().unwrap());
            let error = i16::from_be_bytes(response[pos + 4..pos + 6].try_into().unwrap());
            pos += if version >= 5 { 38 } else { 30 };
            let size = u32::from_be_bytes(response[pos - 4..pos].try_into().unwrap()) as usize;
            rows.push((name, index, error, &response[pos..pos + size]));
            pos += size;
        }
    }
    assert_eq!(pos, response.len());
    rows
}
fn metadata_request() -> Vec<u8> {
    let mut b = header(3, 1);
    b.extend_from_slice(&(-1i32).to_be_bytes());
    b
}
fn delete() -> Vec<u8> {
    let mut b = header(20, 1);
    b.extend_from_slice(&1i32.to_be_bytes());
    string(&mut b, "alpha");
    b.extend_from_slice(&60000i32.to_be_bytes());
    b
}
fn create() -> Vec<u8> {
    let mut b = header(19, 4);
    b.extend_from_slice(&1i32.to_be_bytes());
    string(&mut b, "alpha");
    b.extend_from_slice(&2i32.to_be_bytes());
    b.extend_from_slice(&1i16.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&60000i32.to_be_bytes());
    b.push(0);
    b
}
fn produce(bytes: &[u8], index: i32) -> Vec<u8> {
    let mut b = header(0, 3);
    b.extend_from_slice(&(-1i16).to_be_bytes());
    b.extend_from_slice(&1i16.to_be_bytes());
    b.extend_from_slice(&60000i32.to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    string(&mut b, "alpha");
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&index.to_be_bytes());
    b.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
    b.extend_from_slice(bytes);
    b
}
fn fetch_error(b: &[u8]) -> i16 {
    i16::from_be_bytes(b[27..29].try_into().unwrap())
}
fn watermark(b: &[u8]) -> i64 {
    i64::from_be_bytes(b[29..37].try_into().unwrap())
}
fn records(b: &[u8], v: i16) -> &[u8] {
    let at = if v >= 5 { 61 } else { 53 };
    let n = i32::from_be_bytes(b[at - 4..at].try_into().unwrap()) as usize;
    &b[at..at + n]
}
async fn poll_pending<F: std::future::Future>(
    f: std::pin::Pin<&mut F>,
) -> Result<(), Box<dyn StdError>> {
    let mut f = f;
    std::future::poll_fn(|cx| match f.as_mut().poll(cx) {
        std::task::Poll::Pending => std::task::Poll::Ready(Ok(())),
        std::task::Poll::Ready(_) => std::task::Poll::Ready(Err("waiter completed prematurely")),
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn compacted_fetch_preserves_apache_bytes_holes_timestamps_and_restart(
) -> Result<(), Box<dyn StdError>> {
    use partitionline_broker::{compaction, records};
    let fixtures =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/records-compacted/4.3.1");
    for (name, input, active, fresh, expired, end, sealed_end, retained) in [
        (
            "mixed",
            "cleaner-mixed-input.bin",
            "cleaner-mixed-active-protected.bin",
            "cleaner-first-horizon-sparse.bin",
            "cleaner-equal-horizon-sparse.bin",
            10,
            8,
            2,
        ),
        (
            "null-only",
            "cleaner-nullonly-input.bin",
            "cleaner-nullonly-active-protected.bin",
            "cleaner-nullonly-empty-61.bin",
            "cleaner-nullonly-empty-61.bin",
            3,
            2,
            0,
        ),
        (
            "all-removed",
            "cleaner-allremoved-input.bin",
            "cleaner-allremoved-active-protected.bin",
            "cleaner-intermediate-empty-dropped.bin",
            "cleaner-last-empty-61.bin",
            4,
            3,
            0,
        ),
    ] {
        let root = scratch(name);
        seed(root.clone(), false, false).await?;
        let initial = read(&fixtures.join(input))?;
        let protected = read(&fixtures.join(active))?;
        tokio::task::spawn_blocking({
            let root = root.clone();
            let protected = protected.clone();
            move || -> Result<(), Box<dyn StdError + Send + Sync>> {
                fs::create_dir(root.join("partitions"))?;
                let config =
                    rolling_store(&root).map_err(|e| std::io::Error::other(e.to_string()))?;
                let (mut part, _) = partition::Partition::open_segmented(
                    root.join("partitions/00000000000000000000000000000002-0.segments"),
                    0,
                    config.journal_limits,
                    config.record_limits,
                    config.segment_limits.unwrap(),
                )?;
                part.append(&initial)?;
                part.append(&protected)?;
                assert_eq!(part.next_offset(), end);
                assert_eq!(part.segment_count(), 2);
                Ok(())
            }
        })
        .await?
        .map_err(|e| e as Box<dyn StdError>)?;
        let mut raw_id = [0; 16];
        raw_id[15] = 2;
        let id = TopicId::new(raw_id)?;
        let policy = compaction::Policy::new(1000, compaction::Limits::default())?;
        for (now, expected) in [(2000, fresh), (2999, fresh), (3000, expired)] {
            let router = Router::open_with_compaction_store(
                root.join("catalog.journal"),
                common(),
                rolling_store(&root)?,
                fetch::Limits::default(),
                policy,
            )
            .await?
            .0;
            let outcome = router.compact_partition(id, 0, now).await?;
            assert_eq!(outcome.end_offset, sealed_end);
            let expected = read(&fixtures.join(expected))?;
            let mut whole = expected.clone();
            whole.extend_from_slice(&protected);
            // Holes and empty batches retain the original logical offset span.
            for offset in 0..=end {
                let response = router
                    .respond(fetch_request(
                        6,
                        offset,
                        0,
                        0,
                        1024 * 1024,
                        &[(0, 1024 * 1024)],
                    ))
                    .await?;
                assert_eq!(fetch_error(&response), 0, "{name}/{now}/{offset}");
                assert_eq!(watermark(&response), end);
                assert_eq!(i64::from_be_bytes(response[45..53].try_into().unwrap()), 0);
                let suffix = if offset == end {
                    &[][..]
                } else if offset >= outcome.end_offset {
                    &protected[..]
                } else {
                    &whole[..]
                };
                assert_eq!(records(&response, 6), suffix, "{name}/{now}/{offset}");
            }
            if name == "mixed" {
                let mut query = fixture("list-offsets-v3-timestamp1003").await?;
                let length = query.len();
                query[length - 8..].copy_from_slice(&1004i64.to_be_bytes());
                let response = router.respond(query).await?;
                let length = response.len();
                let (timestamp, offset) = if now < 3000 {
                    (1010i64, 4i64)
                } else {
                    (1011, 5)
                };
                assert_eq!(&response[length - 16..length - 8], timestamp.to_be_bytes());
                assert_eq!(&response[length - 8..], offset.to_be_bytes());
            } else if name == "null-only" || now >= 3000 {
                // Empty compacted headers carry max_timestamp1002 for age
                // hints, but contain no record that can satisfy this query.
                let mut query = fixture("list-offsets-v3-timestamp1003").await?;
                let length = query.len();
                query[length - 8..].copy_from_slice(&1001i64.to_be_bytes());
                let response = router.respond(query).await?;
                let length = response.len();
                let active = records::validate(&protected, records::Limits::default())?;
                let record = active
                    .batches()
                    .next()
                    .ok_or("protected batch")??
                    .records()
                    .next()
                    .ok_or("protected record")??;
                assert_eq!(
                    &response[length - 16..length - 8],
                    record.timestamp.to_be_bytes()
                );
                assert_eq!(&response[length - 8..], record.offset.to_be_bytes());
            }
            // Sparse, horizon and empty stored batches never gain Produce admission.
            assert!(records::validate(&expected, records::Limits::default()).is_err());
            let rejected = router.respond(produce(&expected, 0)).await?;
            assert_ne!(i16::from_be_bytes(rejected[23..25].try_into().unwrap()), 0);
            let at_end = router
                .respond(fetch_request(6, end, 0, 0, 1, &[(0, 1)]))
                .await?;
            assert_eq!(watermark(&at_end), end);
            if now == 3000 {
                assert_eq!(outcome.retained_records, retained);
            }
            router.shutdown().await?;
        }
        // Reopening through the ordinary read profile recognizes the selected
        // sparse generation; append continues at the unchanged exclusive end.
        let router = open_rolling(&root, fetch::Limits::default()).await?;
        let response = router
            .respond(fetch_request(6, 0, 0, 0, 1024 * 1024, &[(0, 1024 * 1024)]))
            .await?;
        let mut expected = read(&fixtures.join(expired))?;
        expected.extend_from_slice(&protected);
        assert_eq!(records(&response, 6), expected);
        assert_eq!(watermark(&response), end);
        let appended = router.respond(produce(&protected, 0)).await?;
        assert_eq!(i16::from_be_bytes(appended[23..25].try_into().unwrap()), 0);
        assert_eq!(
            i64::from_be_bytes(appended[25..33].try_into().unwrap()),
            end
        );
        let count =
            records::validate(&protected, records::Limits::default())?.record_count() as i64;
        let response = router
            .respond(fetch_request(6, end, 0, 0, 1, &[(0, 1)]))
            .await?;
        assert_eq!(watermark(&response), end + count);
        assert_eq!(
            i64::from_be_bytes(records(&response, 6)[..8].try_into().unwrap()),
            end
        );
        router.shutdown().await?;
        clean(root).await?;
    }
    Ok(())
}

#[tokio::test]
async fn independent_apache_read_goldens() -> Result<(), Box<dyn StdError>> {
    let mut observations = Vec::new();
    let mut api_versions_cases = Vec::new();
    let mut count = 0;
    let capture = std::env::var_os("PARTITIONLINE_FETCH_RESPONSE_DIR").map(PathBuf::from);
    for release in ["4.1.2", "4.2.1", "4.3.1"] {
        let dir = base().join(release);
        let lines = tokio::task::spawn_blocking({
            let dir = dir.clone();
            move || read(&dir.join("cases.tsv"))
        })
        .await??;
        let mut versions = Vec::new();
        for line in std::str::from_utf8(&lines)?
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
        {
            let c: Vec<_> = line.split('\t').collect();
            assert_eq!(c.len(), 5);
            assert_eq!(c[3], "log");
            versions.push((c[1].parse::<i16>()?, c[2].parse::<i16>()?));
            let name = c[0];
            let root = scratch(name);
            seed(root.clone(), true, false).await?;
            let router = open(&root, common(), fetch::Limits::default()).await?;
            let (input, expected) = tokio::task::spawn_blocking({
                let dir = dir.clone();
                let name = name.to_owned();
                move || {
                    let path = dir.join(format!("{name}.response.bin"));
                    Ok::<_, std::io::Error>((
                        read(&dir.join(format!("{name}.request.bin")))?,
                        if path.exists() {
                            Some(read(&path)?)
                        } else {
                            None
                        },
                    ))
                }
            })
            .await??;
            let result = router.dispatch(input).await;
            let response_hex = match (c[4], result, expected) {
                ("response", Ok(Some(actual)), Some(expected)) => {
                    assert_eq!(actual, expected, "{release}/{name}");
                    if let Some(capture) = &capture {
                        let dir = capture.join(release);
                        let name = name.to_owned();
                        let bytes = actual.clone();
                        tokio::task::spawn_blocking(move || {
                            fs::create_dir_all(&dir)?;
                            write(&dir.join(format!("{name}.actual-response.bin")), &bytes)
                        })
                        .await??;
                    }
                    format!("\"{}\"", hex(&actual))
                }
                (
                    "structural_reject",
                    Err(metadata::Error::Fetch(
                        fetch::Error::Protocol(_) | fetch::Error::RequestCount,
                    )),
                    None,
                ) => "null".into(),
                (outcome, actual, expected) => {
                    return Err(format!(
                        "{release}/{name}: {outcome} actual{actual:?} expected{expected:?}"
                    )
                    .into())
                }
            };
            observations.push(format!("{{\"release\":\"{release}\",\"case\":\"{name}\",\"outcome\":\"{}\",\"response_hex\":{response_hex}}}",c[4]));
            router.shutdown().await?;
            clean(root).await?;
            count += 1;
        }
        let root = scratch("api-versions");
        seed(root.clone(), false, false).await?;
        let router = open(&root, common(), fetch::Limits::default()).await?;
        for version in 0..=4 {
            let file = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/metadata")
                .join(release)
                .join(format!("api-versions-v{version}.request.bin"));
            let input = tokio::task::spawn_blocking(move || read(&file)).await??;
            let correlation = i32::from_be_bytes(input[4..8].try_into().unwrap());
            let response = router.respond(input).await?;
            assert_eq!(
                advertisement(&response, version),
                vec![
                    (0, 3, 13),
                    (1, 4, 6),
                    (2, 1, 3),
                    (3, 0, 13),
                    (18, 0, 4),
                    (19, 2, 4),
                    (20, 1, 6),
                    (60, 0, 2)
                ]
            );
            api_versions_cases.push(format!("{{\"release\":\"{release}\",\"version\":{version},\"correlation_id\":{correlation},\"header_version\":0,\"response_hex\":\"{}\"}}",hex(&response)));
        }
        router.shutdown().await?;
        clean(root).await?;
        versions.sort_unstable();
        versions.dedup();
        assert_eq!(
            versions,
            vec![(1, 4), (1, 5), (1, 6), (2, 1), (2, 2), (2, 3)]
        );
    }
    assert_eq!(count, 366);
    if let Some(path) = std::env::var_os("PARTITIONLINE_FETCH_REPORT") {
        let list = fetch::DATA_API_VERSIONS
            .iter()
            .map(|a| {
                format!(
                    "{{\"api_key\":{},\"min_version\":{},\"max_version\":{}}}",
                    a.api_key, a.min_version, a.max_version
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let data = format!(
            "{{\"schema_version\":1,\"read_write_api_versions\":[{list}],\"case_results\":[{}],\"api_versions_cases\":[{}]}}\n",
            observations.join(","),api_versions_cases.join(",")
        );
        tokio::task::spawn_blocking(move || write(Path::new(&path), data.as_bytes())).await??;
    }
    Ok(())
}

#[tokio::test]
async fn restart_and_containing_multi_batch_entry_keep_exact_records(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("restart-multi");
    seed(root.clone(), true, true).await?;
    for _ in 0..2 {
        let router = open(&root, common(), fetch::Limits::default()).await?;
        for offset in 0..=4 {
            let name = format!("fetch-v6-offset{offset}");
            let result = router.respond(fixture(&name).await?).await?;
            let path = base().join("4.3.1").join(format!("{name}.response.bin"));
            assert_eq!(
                result,
                tokio::task::spawn_blocking(move || read(&path)).await??
            );
        }
        let response = router
            .respond(fixture("list-offsets-v3-timestamp1003").await?)
            .await?;
        assert_eq!(
            i64::from_be_bytes(response[29..37].try_into().unwrap()),
            1007
        );
        assert_eq!(i64::from_be_bytes(response[37..45].try_into().unwrap()), 1);
        router.shutdown().await?;
    }
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn lazy_empty_reads_and_delete_recreate_resolve_current_identity(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("identity");
    seed(root.clone(), true, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(1, 10000)]))
        .await?;
    assert_eq!(watermark(&response), 0);
    assert!(records(&response, 6).is_empty());
    let dir = root.join("partitions");
    let count =
        tokio::task::spawn_blocking(move || fs::read_dir(dir).map(|files| files.count())).await??;
    assert_eq!(count, 1);
    router.respond(delete()).await?;
    router.respond(create()).await?;
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(watermark(&response), 0);
    assert!(records(&response, 6).is_empty());
    let batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-3.bin"))).await??;
    let ack = router.respond(produce(&batch, 0)).await?;
    assert_eq!(&ack[25..33], &0i64.to_be_bytes());
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(watermark(&response), 1);
    assert_eq!(&records(&response, 6)[16..], &batch[16..]);
    assert_eq!(&records(&response, 6)[12..16], &0i32.to_be_bytes());
    router.shutdown().await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(watermark(&response), 1);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn scan_and_hard_output_limits_fail_without_false_timestamp_miss(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("limits");
    seed(root.clone(), true, false).await?;
    for limits in [
        fetch::Limits::new(103, 100, 100)?,
        fetch::Limits::new(1000, 1, 100)?,
    ] {
        let router = open(&root, common(), limits).await?;
        assert!(matches!(
            router
                .respond(fixture("list-offsets-v3-timestamp1011").await?)
                .await,
            Err(metadata::Error::Fetch(fetch::Error::ScanLimit))
        ));
        let response = router
            .respond(fixture("list-offsets-v3-latest").await?)
            .await?;
        assert_eq!(i64::from_be_bytes(response[37..45].try_into().unwrap()), 4);
        router.shutdown().await?;
    }
    let mut cfg = common();
    cfg.max_response_bytes = 164;
    let router = open(&root, cfg, fetch::Limits::default()).await?;
    assert!(matches!(
        router
            .respond(fetch_request(6, 0, 0, 0, 1, &[(0, 1)]))
            .await,
        Err(metadata::Error::Fetch(fetch::Error::ResponseLimit))
    ));
    router.shutdown().await?;
    let mut cfg = common();
    cfg.max_response_bytes = 165;
    let router = open(&root, cfg, fetch::Limits::default()).await?;
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 1, &[(0, 1)]))
        .await?;
    assert_eq!(response.len(), 165);
    assert_eq!(records(&response, 6).len(), 104);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn wake_between_snapshot_and_receipt_is_not_lost() -> Result<(), Box<dyn StdError>> {
    let root = scratch("wake-race");
    seed(root.clone(), false, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let mut waiter = Box::pin(router.dispatch(fetch_request(6, 0, 30000, 1, 10000, &[(0, 10000)])));
    poll_pending(waiter.as_mut()).await?;
    // FIFO barrier proves the empty snapshot has completed, while its receiver is
    // deliberately unpolled. A subsequent committed append must remain observable.
    barrier(&router).await?;
    let batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-0.bin"))).await??;
    router.respond(produce(&batch, 0)).await?;
    let response = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await??
        .unwrap();
    assert_eq!(watermark(&response), 3);
    let mut expected = batch.clone();
    expected[12..16].copy_from_slice(&0i32.to_be_bytes());
    assert_eq!(records(&response, 6), expected);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn wait_keeps_admission_cancel_releases_and_shutdown_wakes() -> Result<(), Box<dyn StdError>>
{
    let root = scratch("wait-admission");
    seed(root.clone(), false, false).await?;
    let mut cfg = common();
    cfg.max_queued_requests = 1;
    let router = open(&root, cfg, fetch::Limits::default()).await?;
    let input = fetch_request(6, 0, 30000, 1, 10000, &[(0, 10000)]);
    let mut waiter = Box::pin(router.dispatch(input.clone()));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    assert!(matches!(
        router.dispatch(input.clone()).await,
        Err(metadata::Error::QueueFull)
    ));
    drop(waiter);
    let mut waiter = Box::pin(router.dispatch(input));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    router.shutdown().await?;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), waiter).await?,
        Err(metadata::Error::Stopped)
    ));
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn waiting_read_does_not_block_append_and_delete_wakes() -> Result<(), Box<dyn StdError>> {
    let root = scratch("wait-write");
    seed(root.clone(), false, false).await?;
    let mut cfg = common();
    cfg.max_queued_requests = 2;
    let router = open(&root, cfg, fetch::Limits::default()).await?;
    let mut waiter = Box::pin(router.dispatch(fetch_request(6, 0, 30000, 1, 10000, &[(0, 10000)])));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    let batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-0.bin"))).await??;
    let ack =
        tokio::time::timeout(Duration::from_secs(2), router.respond(produce(&batch, 0))).await??;
    assert_eq!(&ack[25..33], &0i64.to_be_bytes());
    let response = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await??
        .unwrap();
    let mut expected = batch.clone();
    expected[12..16].copy_from_slice(&0i32.to_be_bytes());
    assert_eq!(records(&response, 6), expected);
    let mut waiter = Box::pin(router.dispatch(fetch_request(6, 3, 30000, 1, 10000, &[(0, 10000)])));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    router.respond(delete()).await?;
    let response = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await??
        .unwrap();
    assert_eq!(fetch_error(&response), 3);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn split_fetch_preserves_byte_priority_and_rejects_only_repeated_keys(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("split-fetch");
    seed(root.clone(), true, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let mut bravo = create();
    bravo[16..21].copy_from_slice(b"bravo");
    router.respond(bravo).await?;
    let mut batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-0.bin"))).await??;
    let mut append = produce(&batch, 0);
    append[24..29].copy_from_slice(b"bravo");
    router.respond(append).await?;
    batch[12..16].copy_from_slice(&0i32.to_be_bytes());
    let empty: &[u8] = &[];
    for version in 4..=6 {
        // Only the first nonempty batch fits. Grouping alpha/0 with the
        // empty alpha/1 would incorrectly give it priority over bravo/0.
        let input = fetch_blocks(
            version,
            0,
            0,
            0,
            1,
            &[
                ("alpha", &[(1, 10000)]),
                ("bravo", &[(0, 10000)]),
                ("alpha", &[(0, 10000)]),
            ],
        );
        let reply = router.respond(input).await?;
        assert_eq!(
            fetch_rows(&reply, version),
            [
                ("alpha", 1, 0, empty),
                ("bravo", 0, 0, batch.as_slice()),
                ("alpha", 0, 0, empty),
            ]
        );
        let input = fetch_blocks(
            version,
            0,
            0,
            0,
            10000,
            &[
                ("alpha", &[(0, 10000), (1, 10000)]),
                ("bravo", &[(0, 10000)]),
                ("alpha", &[(0, 1)]),
            ],
        );
        let reply = router.respond(input).await?;
        assert_eq!(
            fetch_rows(&reply, version),
            [
                ("alpha", 0, 42, empty),
                ("alpha", 1, 0, empty),
                ("bravo", 0, 0, batch.as_slice()),
                ("alpha", 0, 42, empty),
            ]
        );
    }
    // Exercise the map used beyond the short topic-name scan.
    let keys: Vec<_> = (0..17).chain([0]).map(|index| [(index, 1)]).collect();
    let blocks: Vec<_> = keys.iter().map(|key| ("alpha", key.as_slice())).collect();
    let reply = router.respond(fetch_blocks(6, 0, 0, 0, 1, &blocks)).await?;
    let rows = fetch_rows(&reply, 6);
    assert_eq!(rows.len(), keys.len());
    for (row, key) in rows.iter().zip(keys) {
        let index = key[0].0;
        let error = match index {
            0 => 42,
            1 => 0,
            _ => 3,
        };
        assert_eq!(*row, ("alpha", index, error, empty));
    }
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn split_fetch_waits_for_live_data_and_freezes_initial_misses(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("split-wait");
    seed(root.clone(), false, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let input = fetch_blocks(
        6,
        0,
        30000,
        1,
        10000,
        &[
            ("alpha", &[(2, 10000)]),
            ("bravo", &[(0, 10000)]),
            ("alpha", &[(1, 10000)]),
        ],
    );
    let mut waiter = Box::pin(router.respond(input));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    let mut bravo = create();
    bravo[16..21].copy_from_slice(b"bravo");
    router.respond(bravo).await?;
    let mut batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-0.bin"))).await??;
    router.respond(produce(&batch, 1)).await?;
    let reply = tokio::time::timeout(Duration::from_secs(2), waiter).await??;
    batch[12..16].copy_from_slice(&0i32.to_be_bytes());
    let empty: &[u8] = &[];
    assert_eq!(
        fetch_rows(&reply, 6),
        [
            ("alpha", 2, 3, empty),
            ("bravo", 0, 3, empty),
            ("alpha", 1, 0, batch.as_slice()),
        ]
    );
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn mixed_fetch_waits_for_live_data_but_read_errors_complete() -> Result<(), Box<dyn StdError>>
{
    let root = scratch("mixed-wait");
    seed(root.clone(), false, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let timeout = Duration::from_secs(2);
    for version in 4..=6 {
        for (index, offset, expected) in [(98, 0, 3), (0, 1, 1)] {
            let input = fetch_request(
                version,
                offset,
                30000,
                1,
                10000,
                &[(index, 10000), (99, 10000)],
            );
            let reply = tokio::time::timeout(timeout, router.respond(input)).await??;
            assert_eq!(fetch_error(&reply), expected);
        }
    }
    let input = fetch_request(6, 0, 30000, 1, 10000, &[(0, 10000), (99, 10000)]);
    let mut waiter = Box::pin(router.respond(input));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    let mut batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-0.bin"))).await??;
    let ack = tokio::time::timeout(timeout, router.respond(produce(&batch, 0))).await??;
    assert_eq!(&ack[25..33], &0i64.to_be_bytes());
    let response = tokio::time::timeout(timeout, waiter).await??;
    batch[12..16].copy_from_slice(&0i32.to_be_bytes());
    assert_eq!(records(&response, 6), batch);
    assert_eq!(&response[61 + batch.len()..][..6], &[0, 0, 0, 99, 0, 3]);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn mixed_fetch_freezes_missing_keys_and_wakes_on_live_deletion(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("mixed-delete");
    seed(root.clone(), false, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    // One initially missing topic followed by two live partitions.
    let mut bravo = fetch_request(5, 0, 30000, 1, 10000, &[(0, 10000)]);
    bravo[33..38].copy_from_slice(b"bravo");
    let mut input = bravo.clone();
    input[27..31].copy_from_slice(&2i32.to_be_bytes());
    input.extend_from_slice(&fetch_request(5, 0, 30000, 1, 10000, &[(0, 10000), (1, 10000)])[31..]);
    let mut waiter = Box::pin(router.respond(input));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    let mut new_topic = create();
    new_topic[16..21].copy_from_slice(b"bravo");
    router.respond(new_topic).await?;
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    router.respond(delete()).await?;
    let response = tokio::time::timeout(Duration::from_secs(2), waiter).await??;
    assert_eq!(fetch_error(&response), 3);
    assert_eq!(&response[72..78], &[0, 0, 0, 0, 0, 3]);
    assert_eq!(&response[110..116], &[0, 0, 0, 1, 0, 3]);
    bravo[14..18].copy_from_slice(&0i32.to_be_bytes());
    assert_eq!(fetch_error(&router.respond(bravo).await?), 0);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn absolute_wait_cap_and_minimum_clamping() -> Result<(), Box<dyn StdError>> {
    let root = scratch("deadline");
    seed(root.clone(), false, false).await?;
    let router = open(&root, common(), fetch::Limits::new(1024, 10, 30)?).await?;
    let start = tokio::time::Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        router.respond(fetch_request(6, 0, 60000, 100, 100, &[(0, 100)])),
    )
    .await??;
    assert!(start.elapsed() >= Duration::from_millis(25));
    assert!(records(&response, 6).is_empty());
    // The minimum is clamped to the request maximum, so max0 never waits.
    let response = tokio::time::timeout(
        Duration::from_millis(20),
        router.respond(fetch_request(6, 0, 60000, 100, 0, &[(0, 0)])),
    )
    .await??;
    assert!(records(&response, 6).is_empty());
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

async fn send(socket: &mut TcpStream, input: &[u8]) -> std::io::Result<()> {
    socket
        .write_all(&(input.len() as i32).to_be_bytes())
        .await?;
    socket.write_all(input).await
}
async fn receive(socket: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let n = socket.read_i32().await?;
    if !(0..=128 * 1024).contains(&n) {
        return Err(std::io::Error::other("response size"));
    }
    let mut bytes = vec![0; n as usize];
    socket.read_exact(&mut bytes).await?;
    Ok(bytes)
}

#[tokio::test]
async fn rf1_long_poll_replies_before_handler_deadline_and_reuses_connection(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("rf1-long-poll");
    seed(root.clone(), false, false).await?;
    let (router, _) = Router::open_rf1(
        root.join("catalog.journal"),
        common(),
        produce::Config::new(root.join("partitions")),
        fetch::Limits::default(),
    )
    .await?;
    let router = Arc::new(router);
    let config = transport::Config::new(
        2,
        1,
        128 * 1024,
        128 * 1024,
        Duration::from_secs(5),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )?;
    let mut transport =
        Transport::bind(([127, 0, 0, 1], 0).into(), config, Arc::clone(&router)).await?;
    let mut socket = TcpStream::connect(transport.local_addr()).await?;
    let request = |wait| fetch_request(6, 0, wait, 1, 4096, &[(0, 4096)]);
    let expected = router.respond(request(0)).await?;
    assert!(records(&expected, 6).is_empty());
    for wait in [31_000, 0] {
        send(&mut socket, &request(wait)).await?;
        assert_eq!(receive(&mut socket).await?, expected);
    }
    drop(socket);
    let report = transport.shutdown().await?;
    assert_eq!(report.handler_deadlines, 0);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn real_tcp_supported_goldens_and_unsupported_version_eof() -> Result<(), Box<dyn StdError>> {
    let root = scratch("tcp");
    seed(root.clone(), true, false).await?;
    let router = Arc::new(open(&root, common(), fetch::Limits::default()).await?);
    let mut transport = Transport::bind(
        ([127, 0, 0, 1], 0).into(),
        transport::Config::default(),
        Arc::clone(&router),
    )
    .await?;
    let mut socket = TcpStream::connect(transport.local_addr()).await?;
    for name in [
        "fetch-v4-offset1",
        "fetch-v5-oversized-first-batch",
        "fetch-v6-read-committed-ordinary",
        "list-offsets-v1-timestamp1003",
        "list-offsets-v2-latest",
        "list-offsets-v3-read-committed-latest",
    ] {
        send(&mut socket, &fixture(name).await?).await?;
        let actual = receive(&mut socket).await?;
        let path = base().join("4.3.1").join(format!("{name}.response.bin"));
        assert_eq!(
            actual,
            tokio::task::spawn_blocking(move || read(&path)).await??
        );
    }
    for (key, version) in [(1, 3), (1, 7), (2, 0), (2, 4)] {
        let mut socket = TcpStream::connect(transport.local_addr()).await?;
        send(&mut socket, &header(key, version)).await?;
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), socket.read(&mut byte)).await??,
            0
        );
    }
    transport.shutdown().await?;
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

/// One uncompressed batch of two records, each holding `value` bytes of `fill`.
fn two_record_batch(value: usize, fill: u8) -> Vec<u8> {
    fn varint(out: &mut Vec<u8>, value: i64) {
        let mut bits = ((value << 1) ^ (value >> 63)) as u64;
        while bits >= 0x80 {
            out.push(bits as u8 | 0x80);
            bits >>= 7;
        }
        out.push(bits as u8);
    }
    let mut body = Vec::new();
    body.extend_from_slice(&0i16.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    for _ in 0..2 {
        body.extend_from_slice(&1_000i64.to_be_bytes());
    }
    body.extend_from_slice(&(-1i64).to_be_bytes());
    body.extend_from_slice(&(-1i16).to_be_bytes());
    body.extend_from_slice(&(-1i32).to_be_bytes());
    body.extend_from_slice(&2i32.to_be_bytes());
    for delta in 0..2 {
        let mut record = vec![0];
        varint(&mut record, 0);
        varint(&mut record, delta);
        varint(&mut record, -1);
        varint(&mut record, value as i64);
        record.resize(record.len() + value, fill);
        varint(&mut record, 0);
        varint(&mut body, record.len() as i64);
        body.extend_from_slice(&record);
    }
    let mut batch = Vec::new();
    batch.extend_from_slice(&0i64.to_be_bytes());
    batch.extend_from_slice(&(body.len() as i32 + 9).to_be_bytes());
    batch.extend_from_slice(&0i32.to_be_bytes());
    batch.push(2);
    batch.extend_from_slice(&crc32c::crc32c(&body).to_be_bytes());
    batch.extend_from_slice(&body);
    batch
}

/// Partition 0 mixes small and large entries; partition 1 holds small ones.
/// Returns the stored batches of each, with their base offsets set.
async fn seed_large(router: &Router) -> Result<[Vec<Vec<u8>>; 2], Box<dyn StdError>> {
    let mixed = (0..40)
        .map(|_| 500)
        .chain([20_000, 30_000, 4_000, 20_000])
        .chain((0..30).map(|_| 2_000));
    let sizes = [mixed.collect::<Vec<_>>(), vec![1_000; 40]];
    let mut stored = [Vec::new(), Vec::new()];
    for (index, sizes) in sizes.iter().enumerate() {
        for (n, &size) in sizes.iter().enumerate() {
            let mut batch = two_record_batch(size, n as u8);
            router.respond(produce(&batch, index as i32)).await?;
            batch[..8].copy_from_slice(&(2 * n as i64).to_be_bytes());
            stored[index].push(batch);
        }
    }
    Ok(stored)
}

/// Large reads leave the storage actor. Their bytes must be the stored ones,
/// for every starting offset, limit and mix of partitions, also when the
/// connection reuses the buffer of an earlier response.
#[tokio::test]
async fn large_reads_return_exactly_the_stored_batches() -> Result<(), Box<dyn StdError>> {
    let root = scratch("large-reads");
    seed(root.clone(), false, false).await?;
    let router = Arc::new(open(&root, common(), fetch::Limits::default()).await?);
    let stored = seed_large(&router).await?;
    let mut transport = Transport::bind(
        ([127, 0, 0, 1], 0).into(),
        transport::Config::default(),
        Arc::clone(&router),
    )
    .await?;
    let mut socket = TcpStream::connect(transport.local_addr()).await?;
    for offset in [0i64, 1, 39, 78, 80, 81, 84, 88, 120] {
        for limit in [20_000usize, 32_768, 40_000, 65_000, 100_000] {
            for both in [false, true] {
                let parts = [(0, limit as i32), (1, limit as i32)];
                let parts = if both { &parts[..] } else { &parts[..1] };
                let request = fetch_request(6, offset, 0, 1, 110_000, parts);
                send(&mut socket, &request).await?;
                let response = receive(&mut socket).await?;
                let mut total = 0;
                for (_, index, error, records) in fetch_rows(&response, 6) {
                    let case = format!("offset {offset}, limit {limit}, partition {index}");
                    assert_eq!(
                        error,
                        if index == 1 && offset > 80 { 1 } else { 0 },
                        "{case}"
                    );
                    let from = stored[index as usize].len().min(offset as usize / 2);
                    let log = &stored[index as usize][from..];
                    let whole = log.concat();
                    assert!(whole.starts_with(records), "{case}");
                    // Every batch that fits is there.
                    let room = limit.min(110_000usize.saturating_sub(total));
                    let fits = log
                        .iter()
                        .scan(0, |sum, batch| {
                            *sum += batch.len();
                            (*sum <= room).then_some(*sum)
                        })
                        .last()
                        .unwrap_or(0);
                    assert!(
                        error != 0 || records.len() >= fits,
                        "{case}: {} of {fits}",
                        records.len()
                    );
                    total += records.len();
                }
            }
        }
    }
    drop(socket);
    transport.shutdown().await?;
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

/// Bytes that changed on disk are never returned by a large read, and only
/// their own partition fails.
#[tokio::test]
async fn a_large_read_of_damaged_bytes_fails_only_its_partition() -> Result<(), Box<dyn StdError>> {
    use std::io::{Seek, SeekFrom};
    let root = scratch("large-read-damage");
    seed(root.clone(), false, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let stored = seed_large(&router).await?;
    let path = root.join("partitions/00000000000000000000000000000002-0.journal");
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut file = fs::OpenOptions::new().read(true).write(true).open(path)?;
        let mut byte = [0];
        file.seek(SeekFrom::Start(70_000))?;
        file.read_exact(&mut byte)?;
        file.seek(SeekFrom::Start(70_000))?;
        file.write_all(&[byte[0] ^ 1])
    })
    .await??;
    let parts = [(1, 100_000), (0, 100_000)];
    for _ in 0..2 {
        let response = router
            .respond(fetch_request(6, 0, 0, 1, 1_000_000, &parts))
            .await?;
        let rows = fetch_rows(&response, 6);
        assert_eq!((rows[0].1, rows[0].2), (1, 0));
        assert_eq!(rows[0].3, stored[1].concat());
        assert_eq!((rows[1].1, rows[1].2), (0, 56));
        assert!(rows[1].3.is_empty());
    }
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

/// Independent actual Apache/native peer harness; normal test runs are inert.
#[tokio::test]
async fn serve_live_probe() -> Result<(), Box<dyn StdError>> {
    let Some(port) = std::env::var_os("PARTITIONLINE_FETCH_LIVE_PORT") else {
        return Ok(());
    };
    let port: u16 = port.to_str().ok_or("port")?.parse()?;
    let root = PathBuf::from(std::env::var_os("PARTITIONLINE_FETCH_LIVE_DIR").ok_or("directory")?);
    let mut cfg = common();
    cfg.advertised_port = port;
    let store = match std::env::var_os("PARTITIONLINE_FETCH_LIVE_SEGMENTS") {
        None => produce::Config::new(root.join("partitions")),
        Some(value) if value == "1" => rolling_store(&root)?,
        Some(_) => return Err("PARTITIONLINE_FETCH_LIVE_SEGMENTS must be1 when set".into()),
    };
    let compaction = match std::env::var_os("PARTITIONLINE_FETCH_LIVE_COMPACTION") {
        None => false,
        Some(value) if value == "1" && store.segment_limits.is_some() => true,
        Some(_) => return Err("live compaction requires COMPACTION=1 and SEGMENTS=1".into()),
    };
    let opened = if compaction {
        Router::open_with_compaction_store(
            root.join("catalog.journal"),
            cfg,
            store,
            fetch::Limits::default(),
            partitionline_broker::compaction::Policy::new(
                1000,
                partitionline_broker::compaction::Limits::default(),
            )?,
        )
        .await?
    } else {
        Router::open_with_read_store(
            root.join("catalog.journal"),
            cfg,
            store,
            fetch::Limits::default(),
        )
        .await?
    };
    let router = Arc::new(opened.0);
    let mut transport = Transport::bind(
        ([127, 0, 0, 1], port).into(),
        transport::Config::default(),
        Arc::clone(&router),
    )
    .await?;
    tokio::task::spawn_blocking({
        let root = root.clone();
        move || write(&root.join("ready"), b"ready")
    })
    .await??;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    loop {
        let stop = tokio::task::spawn_blocking({
            let root = root.clone();
            move || root.join("stop").exists()
        })
        .await?;
        if stop || tokio::time::Instant::now() >= deadline {
            break;
        }
        if compaction {
            // This local test operator is independent of the Kafka wire profile.
            // Peers atomically rename exactly [topic UUID16, partition4, clock8].
            let command = tokio::task::spawn_blocking({
                let root = root.clone();
                move || -> std::io::Result<Option<[u8; 28]>> {
                    let path = root.join("compact-request");
                    let metadata = match fs::symlink_metadata(&path) {
                        Ok(metadata) => metadata,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                            return Ok(None);
                        }
                        Err(error) => return Err(error),
                    };
                    if !metadata.is_file() || metadata.len() != 28 {
                        return Err(std::io::Error::other("invalid local compaction request"));
                    }
                    let mut bytes = [0; 28];
                    File::open(path)?.read_exact(&mut bytes)?;
                    Ok(Some(bytes))
                }
            })
            .await??;
            if let Some(command) = command {
                let topic = TopicId::new(command[..16].try_into()?)?;
                let partition = i32::from_be_bytes(command[16..20].try_into()?);
                let now = i64::from_be_bytes(command[20..].try_into()?);
                let result = router.compact_partition(topic, partition, now).await?;
                let receipt = format!(
                    "{{\"start_offset\":{},\"end_offset\":{},\"scanned_records\":{},\"retained_records\":{},\"rewritten_segments\":{},\"bytes_before\":{},\"bytes_after\":{}}}\n",
                    result.start_offset, result.end_offset, result.scanned_records,
                    result.retained_records, result.rewritten_segments,
                    result.bytes_before, result.bytes_after,
                );
                tokio::task::spawn_blocking({
                    let root = root.clone();
                    move || -> std::io::Result<()> {
                        write(&root.join("compact-result.tmp"), receipt.as_bytes())?;
                        fs::remove_file(root.join("compact-request"))?;
                        fs::rename(root.join("compact-result.tmp"), root.join("compact-result"))
                    }
                })
                .await??;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    transport.shutdown().await?;
    router.shutdown().await?;
    Ok(())
}

async fn barrier(router: &Router) -> Result<(), Box<dyn StdError>> {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match router.respond(metadata_request()).await {
                Ok(_) => return Ok::<_, metadata::Error>(()),
                Err(metadata::Error::QueueFull) => tokio::task::yield_now().await,
                Err(error) => return Err(error),
            }
        }
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn read_store_enforces_combined_retained_bytes() -> Result<(), Box<dyn StdError>> {
    let root = scratch("retained-bytes");
    seed(root.clone(), true, false).await?;
    let mut cfg = common();
    cfg.max_queued_requests = 1;
    let ceiling = cfg.protocol_limits.max_request_bytes() + cfg.max_response_bytes;
    assert!(matches!(
        Router::open_with_read_store(
            root.join("catalog.journal"),
            cfg.clone(),
            produce::Config::new(root.join("partitions")),
            fetch::Limits::default().with_retained_bytes(ceiling - 1)?
        )
        .await,
        Err(metadata::Error::Fetch(fetch::Error::InvalidLimits))
    ));
    let router = open(
        &root,
        cfg,
        fetch::Limits::default().with_retained_bytes(ceiling)?,
    )
    .await?;
    let input = fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]);
    let result = router.respond(input).await?;
    assert_eq!(watermark(&result), 4);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn registered_handle_corruption_poison_wakes_waiters_and_maps_legacy_errors(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("read-poison");
    seed(root.clone(), true, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let mut waiter = Box::pin(router.dispatch(fetch_request(6, 4, 30000, 1, 10000, &[(0, 10000)])));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    poll_pending(waiter.as_mut()).await?;
    let path = root.join("partitions/00000000000000000000000000000002-0.journal");
    tokio::task::spawn_blocking(move || {
        let mut bytes = read(&path)?;
        let end = bytes.len() - 1;
        bytes[end] ^= 1;
        write(&path, &bytes)
    })
    .await??;
    let response = router
        .respond(fetch_request(4, 0, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(fetch_error(&response), 6);
    assert!(records(&response, 4).is_empty());
    let response = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await??
        .unwrap();
    assert_eq!(fetch_error(&response), 56);
    let response = router
        .respond(fetch_request(5, 0, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(fetch_error(&response), 6);
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(1, 10000)]))
        .await?;
    assert_eq!(fetch_error(&response), 0);
    assert_eq!(watermark(&response), 0);
    router.shutdown().await?;
    assert!(matches!(
        Router::open_with_read_store(
            root.join("catalog.journal"),
            common(),
            produce::Config::new(root.join("partitions")),
            fetch::Limits::default()
        )
        .await,
        Err(metadata::Error::Produce(produce::Error::Partition(_)))
    ));
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn global_first_batch_exception_and_request_order_preserve_capped_reads(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("global-first");
    seed(root.clone(), true, true).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-3.bin"))).await??;
    router.respond(produce(&batch, 1)).await?;
    // One global exception, not one oversized exception per partition. Later
    // partitions keep their watermarks but have empty bytes until next fetch.
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 1, &[(1, 1), (0, 1)]))
        .await?;
    assert_eq!(records(&response, 6).len(), 78);
    let second = 61 + 78;
    assert_eq!(&response[second..second + 4], &0i32.to_be_bytes());
    assert_eq!(&response[second + 6..second + 14], &4i64.to_be_bytes());
    assert_eq!(&response[second + 34..second + 38], &0i32.to_be_bytes());
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 104, &[(0, 104)]))
        .await?;
    assert_eq!(records(&response, 6).len(), 104);
    let response = router
        .respond(fetch_request(6, 3, 0, 0, 78, &[(0, 78)]))
        .await?;
    assert_eq!(records(&response, 6), batch);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn transactional_control_and_idempotent_writes_cannot_change_committed_visibility(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("ordinary-committed");
    seed(root.clone(), true, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/produce/4.3.1");
    let rows = tokio::task::spawn_blocking({
        let dir = dir.clone();
        move || read(&dir.join("cases.tsv"))
    })
    .await??;
    let mut checked = 0;
    for line in std::str::from_utf8(&rows)?.lines() {
        let fields: Vec<_> = line.split('\t').collect();
        if fields.len() != 5 {
            continue;
        }
        if fields[0].contains("transaction")
            || fields[0].contains("control")
            || fields[0].contains("idempotent")
        {
            let file = dir.join(format!("{}.request.bin", fields[0]));
            let request = tokio::task::spawn_blocking(move || read(&file)).await??;
            let response = router.respond(request).await?;
            let at = if fields[2].parse::<i16>()? >= 9 {
                27
            } else {
                23
            };
            assert_ne!(
                i16::from_be_bytes(response[at..at + 2].try_into().unwrap()),
                0
            );
            checked += 1;
        }
    }
    assert!(checked >= 3);
    let response = router
        .respond(fixture("fetch-v6-read-committed-ordinary").await?)
        .await?;
    assert_eq!(&response[29..37], &4i64.to_be_bytes());
    assert_eq!(&response[37..45], &4i64.to_be_bytes());
    assert_eq!(&response[53..57], &0i32.to_be_bytes());
    let expected = base().join("4.3.1/fetch-v6-read-committed-ordinary.response.bin");
    assert_eq!(
        response,
        tokio::task::spawn_blocking(move || read(&expected)).await??
    );
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn transport_deadline_cancels_wait_and_releases_read_admission(
) -> Result<(), Box<dyn StdError>> {
    struct ObservedFetch {
        router: Arc<Router>,
        admitted: tokio::sync::watch::Sender<bool>,
    }
    impl transport::Handler for ObservedFetch {
        type Error = metadata::Error;

        async fn handle(&self, request: Vec<u8>) -> Result<Option<Vec<u8>>, Self::Error> {
            self.router.dispatch(request).await
        }

        async fn exchange_request(
            &self,
            peer: &transport::Peer,
            request: Vec<u8>,
            spare: Vec<u8>,
        ) -> Result<transport::ExchangeOutcome, Self::Error> {
            let is_fetch = request.get(..2) == Some(&[0, 1]);
            let inner =
                transport::Handler::exchange_request(self.router.as_ref(), peer, request, spare);
            tokio::pin!(inner);
            std::future::poll_fn(|cx| {
                let result = std::future::Future::poll(inner.as_mut(), cx);
                if is_fetch && result.is_pending() {
                    self.admitted.send_replace(true);
                }
                result
            })
            .await
        }
    }

    let root = scratch("tcp-cancel");
    seed(root.clone(), false, false).await?;
    let mut cfg = common();
    cfg.max_queued_requests = 1;
    let router = Arc::new(open(&root, cfg, fetch::Limits::default()).await?);
    let transport_config = transport::Config::new(
        4,
        4,
        128 * 1024,
        128 * 1024,
        Duration::from_secs(2),
        Duration::from_secs(2),
        Duration::from_secs(2),
    )?;
    let (admitted, mut admission) = tokio::sync::watch::channel(false);
    let handler = Arc::new(ObservedFetch {
        router: Arc::clone(&router),
        admitted,
    });
    let mut transport =
        Transport::bind(([127, 0, 0, 1], 0).into(), transport_config, handler).await?;
    let mut phase = "initial Fetch connect";
    let result = match tokio::time::timeout(Duration::from_secs(15), async {
        let mut socket = TcpStream::connect(transport.local_addr()).await?;
        phase = "initial Fetch send";
        send(
            &mut socket,
            &fetch_request(6, 0, 30000, 1, 10000, &[(0, 10000)]),
        )
        .await?;
        phase = "initial Fetch admission";
        tokio::time::timeout(Duration::from_secs(5), async {
            while !*admission.borrow_and_update() {
                admission.changed().await?;
            }
            Ok::<_, tokio::sync::watch::error::RecvError>(())
        })
        .await??;
        // The FIFO barrier completes after the first snapshot leaves the actor
        // queue. QueueFull here therefore checks the separately held data permit.
        phase = "pending snapshot actor barrier";
        barrier(&router).await?;
        phase = "pending Fetch permit";
        let occupied = router
            .respond(fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]))
            .await;
        if !matches!(&occupied, Err(metadata::Error::QueueFull)) {
            return Err(format!("pending Fetch did not hold admission: {occupied:?}").into());
        }
        phase = "initial Fetch deadline EOF";
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), socket.read(&mut byte)).await??,
            0
        );
        // Canceled actor work can outlive the handler. Drain earlier queued or
        // claimed work before testing fresh admission.
        phase = "canceled snapshot actor barrier";
        barrier(&router).await?;
        phase = "Produce fixture read";
        let batch =
            tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-0.bin"))).await??;
        phase = "fresh Produce connect";
        let mut socket = TcpStream::connect(transport.local_addr()).await?;
        phase = "fresh Produce send";
        send(&mut socket, &produce(&batch, 0)).await?;
        phase = "fresh Produce acknowledgement";
        let ack = receive(&mut socket).await?;
        assert_eq!(&ack[25..33], &0i64.to_be_bytes());
        phase = "fresh Fetch send";
        send(
            &mut socket,
            &fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]),
        )
        .await?;
        phase = "fresh Fetch response";
        let response = receive(&mut socket).await?;
        assert_eq!(&records(&response, 6)[16..], &batch[16..]);
        Ok::<_, Box<dyn StdError>>(())
    })
    .await
    {
        Ok(result) => result,
        Err(error) => Err(Box::new(error) as Box<dyn StdError>),
    };
    let report = tokio::time::timeout(Duration::from_secs(10), transport.shutdown()).await;
    if let Err(error) = &result {
        eprintln!("transport admission failed at {phase}: {error:?}; report={report:?}");
    }
    let report = report??;
    tokio::time::timeout(Duration::from_secs(10), router.shutdown()).await??;
    tokio::time::timeout(Duration::from_secs(10), clean(root)).await??;
    result?;
    assert_eq!(report.handler_deadlines, 1);
    Ok(())
}

#[tokio::test]
async fn transport_joined_shutdown_cancels_live_long_poll_without_stopping_store(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("tcp-stop");
    seed(root.clone(), false, false).await?;
    let mut cfg = common();
    cfg.max_queued_requests = 1;
    let router = Arc::new(open(&root, cfg, fetch::Limits::default()).await?);
    let (admitted, mut admission) = tokio::sync::watch::channel(false);
    let handler_router = Arc::clone(&router);
    let handler = Arc::new(move |request| {
        let router = Arc::clone(&handler_router);
        let admitted = admitted.clone();
        async move {
            let dispatch = router.dispatch(request);
            tokio::pin!(dispatch);
            std::future::poll_fn(|cx| {
                let result = std::future::Future::poll(dispatch.as_mut(), cx);
                // Dispatch acquires its data permit before its first await.
                // Observe the socket's pending handler without competing for it.
                if result.is_pending() {
                    admitted.send_replace(true);
                }
                result
            })
            .await
        }
    });
    let mut transport = Transport::bind(
        ([127, 0, 0, 1], 0).into(),
        transport::Config::default(),
        handler,
    )
    .await?;
    let mut socket = TcpStream::connect(transport.local_addr()).await?;
    send(
        &mut socket,
        &fetch_request(6, 0, 30000, 1, 10000, &[(0, 10000)]),
    )
    .await?;
    // Repeated try-acquire probes could take the only permit before the socket
    // handler, close that connection on QueueFull, and then wait forever.
    tokio::time::timeout(Duration::from_secs(2), async {
        while !*admission.borrow_and_update() {
            admission.changed().await?;
        }
        Ok::<_, tokio::sync::watch::error::RecvError>(())
    })
    .await??;
    assert!(matches!(
        router
            .respond(fetch_request(6, 0, 0, 0, 0, &[(0, 0)]))
            .await,
        Err(metadata::Error::QueueFull)
    ));
    let report = tokio::time::timeout(Duration::from_secs(2), transport.shutdown()).await??;
    assert_eq!(report.worker_failures, 0);
    let mut byte = [0];
    assert_eq!(socket.read(&mut byte).await?, 0);
    // Canceled work can outlive the handler and retain a queue slot or permit.
    // Drain earlier actor work before checking fresh admission.
    barrier(&router).await?;
    let result = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(watermark(&result), 0);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

fn advertisement(response: &[u8], version: i16) -> Vec<(i16, i16, i16)> {
    assert_eq!(&response[4..6], &0i16.to_be_bytes());
    let (count, mut at) = if version >= 3 {
        (usize::from(response[6]) - 1, 7)
    } else {
        (
            i32::from_be_bytes(response[6..10].try_into().unwrap()) as usize,
            10,
        )
    };
    let mut result = Vec::new();
    for _ in 0..count {
        result.push((
            i16::from_be_bytes(response[at..at + 2].try_into().unwrap()),
            i16::from_be_bytes(response[at + 2..at + 4].try_into().unwrap()),
            i16::from_be_bytes(response[at + 4..at + 6].try_into().unwrap()),
        ));
        at += 6;
        if version >= 3 {
            assert_eq!(response[at], 0);
            at += 1;
        }
    }
    if version >= 1 {
        assert_eq!(&response[at..at + 4], &0i32.to_be_bytes());
        at += 4;
    }
    if version >= 3 {
        assert_eq!(response[at], 0);
        at += 1;
    }
    assert_eq!(at, response.len());
    result
}

#[tokio::test]
async fn describe_cluster_checks_endpoint_tags_and_bounds() -> Result<(), Box<dyn StdError>> {
    use partitionline_broker::protocol::{self, Error as ProtocolError};
    let root = scratch("describe-cluster");
    seed(root.clone(), false, false).await?;
    let mut config = metadata::Config::new(7, "[::1]".into(), 19095, "c".repeat(128));
    config.protocol_limits = protocol::Limits::new(128, 1)?;
    let router = open(&root, config.clone(), fetch::Limits::default()).await?;
    let request = |version, fields: &[u8]| {
        let mut request = header(60, version);
        request.extend_from_slice(fields);
        request
    };
    // Unknown tags on both header and body must not shift the known fields.
    let normal = request(2, &[1, 9, 1, 42, 0, 1, 0, 1, 3, 1, 42]);
    let response = router.respond(normal.clone()).await?;
    assert_eq!(&response[12..15], &[1, 129, 1]); // endpoint, compact cluster length
    assert_eq!(&response[15..143], config.cluster_id.as_bytes());
    assert_eq!(&response[143..147], &7i32.to_be_bytes());
    assert_eq!(response[147], 2);
    assert_eq!(&response[148..152], &7i32.to_be_bytes());
    assert_eq!(&response[152..156], b"\x04::1");
    assert_eq!(&response[163..167], &i32::MIN.to_be_bytes());

    for (endpoint, error) in [(2, 114i16), (0, 115), (255, 115)] {
        let reply = router.respond(request(2, &[0, 1, endpoint, 1, 0])).await?;
        assert_eq!(&reply[9..11], &error.to_be_bytes());
        assert!(reply[11] > 1); // diagnostic message
        let fields = 11 + usize::from(reply[11]);
        // Broker endpoint, empty cluster id, controller -1, no brokers,
        // omitted authorized operations and no tagged fields.
        assert_eq!(
            &reply[fields..],
            &[1, 1, 255, 255, 255, 255, 1, 128, 0, 0, 0, 0]
        );
    }
    for malformed in [
        &[0, 2, 1, 0, 0][..], // invalid operations flag
        &[0, 0, 1, 2, 0],     // invalid fenced flag
        &[0, 0, 1, 0],        // truncated
        &[0, 0, 1, 0, 2],     // tag count over limit
        &[0, 0, 2, 0, 0, 0],  // trailing byte, even on an endpoint error
    ] {
        assert!(router.respond(request(2, malformed)).await.is_err());
    }
    assert!(matches!(
        router.respond(request(3, &[0])).await,
        Err(metadata::Error::UnsupportedVersion {
            api_key: 60,
            version: 3
        })
    ));
    assert!(matches!(
        router.respond(request(2, &[0; 128])).await,
        Err(metadata::Error::Protocol(ProtocolError::RequestTooLarge))
    ));
    router.shutdown().await?;
    config.max_response_bytes = 64;
    let bounded = open(&root, config.clone(), fetch::Limits::default()).await?;
    assert!(matches!(
        bounded.respond(normal).await,
        Err(metadata::Error::ResponseLimit)
    ));
    // Eight keys fit a 64-byte cap in the classic layout. Flexible entries
    // also carry tag buffers and need 68 bytes. Never truncate the profile.
    let mut versions = header(18, 4);
    versions.extend_from_slice(&[0, 2, b'c', 2, b'1', 0]);
    assert_eq!(bounded.respond(header(18, 0)).await?.len(), 58);
    assert!(matches!(
        bounded.respond(versions.clone()).await,
        Err(metadata::Error::ResponseLimit)
    ));
    bounded.shutdown().await?;
    config.max_response_bytes = 68;
    let exact = open(&root, config, fetch::Limits::default()).await?;
    assert_eq!(exact.respond(versions).await?.len(), 68);
    exact.shutdown().await?;
    clean(root).await
}

#[tokio::test]
async fn explicit_read_profile_preserves_metadata_and_produce_advertisements(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("profiles");
    seed(root.clone(), false, false).await?;
    let metadata = Router::open(root.join("catalog.journal"), common())
        .await?
        .0;
    for version in 0..=4 {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/metadata/4.3.1");
        let (request, expected) = tokio::task::spawn_blocking(move || {
            Ok::<_, std::io::Error>((
                read(&dir.join(format!("api-versions-v{version}.request.bin")))?,
                read(&dir.join(format!("api-versions-v{version}.response.bin")))?,
            ))
        })
        .await??;
        assert_eq!(metadata.respond(request).await?, expected);
    }
    for key in [0, 1, 2, 60] {
        assert!(
            matches!(metadata.respond(header(key,3)).await,Err(metadata::Error::Protocol(partitionline_broker::protocol::Error::UnimplementedApi(k))) if k==key)
        );
    }
    metadata.shutdown().await?;
    let producer = Router::open_with_store(
        root.join("catalog.journal"),
        common(),
        produce::Config::new(root.join("partitions")),
    )
    .await?
    .0;
    for version in 0..=4 {
        let file = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/metadata/4.3.1")
            .join(format!("api-versions-v{version}.request.bin"));
        let request = tokio::task::spawn_blocking(move || read(&file)).await??;
        assert_eq!(
            advertisement(&producer.respond(request).await?, version),
            vec![(0, 3, 13), (3, 0, 13), (18, 0, 4), (19, 2, 4), (20, 1, 6)]
        );
    }
    for key in [1, 2, 60] {
        assert!(
            matches!(producer.respond(header(key,4)).await,Err(metadata::Error::Protocol(partitionline_broker::protocol::Error::UnimplementedApi(k))) if k==key)
        );
    }
    producer.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn malformed_counts_prefixes_duplicates_and_semantic_bounds_never_mutate(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("malformed");
    seed(root.clone(), true, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let canonical = fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]);
    for n in 4..canonical.len() {
        assert!(
            router.respond(canonical[..n].to_vec()).await.is_err(),
            "prefix{n}"
        );
    }
    for count in [-1, i32::MAX] {
        let mut input = canonical.clone();
        input[27..31].copy_from_slice(&count.to_be_bytes());
        assert!(router.respond(input).await.is_err());
    }
    for at in [10, 14, 18, 22] {
        let mut input = canonical.clone();
        input[at..at + 4].copy_from_slice(&(-2i32).to_be_bytes());
        let response = router.respond(input).await?;
        assert_eq!(fetch_error(&response), 42);
    }
    let mut input = canonical.clone();
    input[26] = 2;
    assert_eq!(fetch_error(&router.respond(input).await?), 42);
    let response = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(0, 10000), (0, 10000)]))
        .await?;
    assert_eq!(fetch_error(&response), 42);
    assert!(records(&response, 6).is_empty());
    let second = 61;
    assert_eq!(&response[second + 4..second + 6], &42i16.to_be_bytes());
    let response = router.respond(canonical).await?;
    assert_eq!(watermark(&response), 4);
    let expected = base().join("4.3.1/log-batch-0.bin");
    assert_eq!(
        &records(&response, 6)[..104],
        tokio::task::spawn_blocking(move || read(&expected)).await??
    );
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn list_offsets_answers_earliest_and_latest_for_one_partition(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("list-both");
    seed(root.clone(), true, false).await?;
    let router = open(&root, common(), fetch::Limits::default()).await?;
    let response = router
        .respond(list_offsets_request(&[(0, -2), (0, -1)]))
        .await?;
    assert_eq!(
        list_offset_results(&response),
        vec![(0, 0, -1, 0), (0, 0, -1, 4)]
    );
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[tokio::test]
async fn kafka_list_offsets_checks_raw_limits_then_rejects_duplicates_before_reading(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("list-kafka");
    seed(root.clone(), true, false).await?;
    let mut config = common();
    // Two output rows fit (63 bytes). A third row or a timestamp scan cannot.
    config.max_response_bytes = 64;
    let router = open(&root, config, fetch::Limits::new(1, 1, 10)?)
        .await?
        .with_list_offsets_mode(fetch::ListOffsetsMode::Kafka);

    let mut trailing = list_offsets_request(&[(0, -2), (0, -1)]);
    trailing.push(0);
    assert!(matches!(
        router.respond(trailing).await,
        Err(metadata::Error::Fetch(fetch::Error::Protocol(_)))
    ));
    assert!(matches!(
        router.respond(list_offsets_request(&[(0, -1); 1025])).await,
        Err(metadata::Error::Fetch(fetch::Error::RequestCount))
    ));
    let response = router
        .respond(list_offsets_request(&[(0, 0), (1, -1), (0, -2), (0, -3)]))
        .await?;
    assert_eq!(response.len(), 63);
    assert_eq!(
        list_offset_results(&response),
        vec![(0, 42, -1, -1), (1, 0, -1, 0)]
    );
    let response = router
        .respond(list_offsets_request(&[(99, -3), (77, -1)]))
        .await?;
    assert_eq!(
        list_offset_results(&response),
        vec![(99, 35, -1, -1), (77, 3, -1, -1)]
    );
    let response = router.respond(list_offsets_request(&[])).await?;
    assert_eq!(response, [0, 0, 0, 77, 0, 0, 0, 0]);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

#[test]
fn invalid_local_read_limits_are_rejected_before_io() {
    for bounds in [
        (0, 1, 1),
        (64 * 1024 * 1024 + 1, 1, 1),
        (1, 0, 1),
        (1, 65537, 1),
        (1, 1, 0),
        (1, 1, 600001),
    ] {
        assert!(matches!(
            fetch::Limits::new(bounds.0, bounds.1, bounds.2),
            Err(fetch::Error::InvalidLimits)
        ));
    }
    for bytes in [0, 1024 * 1024 * 1024 + 1] {
        assert!(matches!(
            fetch::Limits::default().with_retained_bytes(bytes),
            Err(fetch::Error::InvalidLimits)
        ));
    }
}

fn rolling_store(root: &Path) -> Result<produce::Config, Box<dyn StdError>> {
    let mut config = produce::Config::new(root.join("partitions"));
    config.segment_limits = Some(partitionline_broker::segments::Limits::new(
        150,
        64,
        4096,
        16,
        1 << 30,
        2 * 1024 * 1024,
        64 * 1024 * 1024,
    )?);
    Ok(config)
}
async fn open_rolling(root: &Path, limits: fetch::Limits) -> Result<Router, Box<dyn StdError>> {
    Ok(Router::open_with_read_store(
        root.join("catalog.journal"),
        common(),
        rolling_store(root)?,
        limits,
    )
    .await?
    .0)
}
async fn seed_rolling(root: PathBuf) -> Result<(), Box<dyn StdError>> {
    seed(root.clone(), false, false).await?;
    tokio::task::spawn_blocking(move || -> Result<(), Box<dyn StdError + Send + Sync>> {
        fs::create_dir(root.join("partitions"))?;
        let config = produce::Config::new(root.join("partitions"));
        let limits = partitionline_broker::segments::Limits::new(
            150,
            64,
            4096,
            16,
            1 << 30,
            2 * 1024 * 1024,
            64 * 1024 * 1024,
        )?;
        let (mut part, _) = partition::Partition::open_segmented(
            root.join("partitions/00000000000000000000000000000002-0.segments"),
            0,
            config.journal_limits,
            config.record_limits,
            limits,
        )?;
        part.append(&read(&base().join("4.3.1/log-batch-0.bin"))?)?;
        part.append(&read(&base().join("4.3.1/log-batch-3.bin"))?)?;
        assert_eq!(part.segment_count(), 2);
        Ok(())
    })
    .await?
    .map_err(|e| e as Box<dyn StdError>)?;
    Ok(())
}
#[tokio::test]
async fn rolling_real_router_replays_all_independent_read_goldens() -> Result<(), Box<dyn StdError>>
{
    let mut observations = Vec::new();
    let capture = std::env::var_os("PARTITIONLINE_SEGMENTS_RESPONSE_DIR").map(PathBuf::from);
    for release in ["4.1.2", "4.2.1", "4.3.1"] {
        let directory = base().join(release);
        let lines = tokio::task::spawn_blocking({
            let d = directory.clone();
            move || read(&d.join("cases.tsv"))
        })
        .await??;
        for line in std::str::from_utf8(&lines)?
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
        {
            let c: Vec<_> = line.split('\t').collect();
            assert_eq!(c.len(), 5);
            let name = c[0];
            let root = scratch(name);
            seed_rolling(root.clone()).await?;
            let router = open_rolling(&root, fetch::Limits::default()).await?;
            let (input, expected) = tokio::task::spawn_blocking({
                let d = directory.clone();
                let n = name.to_owned();
                move || {
                    Ok::<_, std::io::Error>((
                        read(&d.join(format!("{n}.request.bin")))?,
                        if d.join(format!("{n}.response.bin")).exists() {
                            Some(read(&d.join(format!("{n}.response.bin")))?)
                        } else {
                            None
                        },
                    ))
                }
            })
            .await??;
            let result = router.dispatch(input).await;
            let response_hex = match (c[4], result, expected) {
                ("response", Ok(Some(actual)), Some(expected)) => {
                    assert_eq!(actual, expected, "rolling {release}/{name}");
                    if let Some(capture) = &capture {
                        let d = capture.join(release);
                        let n = name.to_owned();
                        let b = actual.clone();
                        tokio::task::spawn_blocking(move || {
                            fs::create_dir_all(&d)?;
                            write(&d.join(format!("{n}.actual-response.bin")), &b)
                        })
                        .await??;
                    }
                    format!("\"{}\"", hex(&actual))
                }
                (
                    "structural_reject",
                    Err(metadata::Error::Fetch(
                        fetch::Error::Protocol(_) | fetch::Error::RequestCount,
                    )),
                    None,
                ) => "null".into(),
                (outcome, actual, expected) => {
                    return Err(format!(
                        "rolling {release}/{name} {outcome}: actual{actual:?} expected{expected:?}"
                    )
                    .into())
                }
            };
            observations.push(format!("{{\"release\":\"{release}\",\"case\":\"{name}\",\"outcome\":\"{}\",\"response_hex\":{response_hex}}}",c[4]));
            router.shutdown().await?;
            clean(root).await?;
        }
    }
    assert_eq!(observations.len(), 366);
    if let Some(out) = std::env::var_os("PARTITIONLINE_SEGMENTS_REPORT") {
        let bytes=format!("{{\"schema\":1,\"scope\":\"actual rolling Router7; data/index recovery certified before dispatch; original366 Apache read fixtures\",\"roll_bytes\":150,\"case_count\":366,\"case_results\":[{}]}}\n",observations.join(",")).into_bytes();
        let out = PathBuf::from(out);
        tokio::task::spawn_blocking(move || write(&out, &bytes)).await??;
    }
    Ok(())
}
#[tokio::test]
async fn rolling_actual_tcp_restart_keeps_whole_batch_offsets_and_oversized_rules(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("rolling-tcp");
    seed_rolling(root.clone()).await?;
    for _ in 0..2 {
        let router = Arc::new(open_rolling(&root, fetch::Limits::default()).await?);
        let mut transport = Transport::bind(
            ([127, 0, 0, 1], 0).into(),
            transport::Config::default(),
            Arc::clone(&router),
        )
        .await?;
        let mut socket = TcpStream::connect(transport.local_addr()).await?;
        for name in [
            "fetch-v4-offset1",
            "fetch-v5-oversized-first-batch",
            "fetch-v6-offset3",
            "list-offsets-v1-timestamp1003",
            "list-offsets-v2-latest",
            "list-offsets-v3-timestamp1011",
        ] {
            send(&mut socket, &fixture(name).await?).await?;
            let actual = receive(&mut socket).await?;
            let p = base().join("4.3.1").join(format!("{name}.response.bin"));
            assert_eq!(
                actual,
                tokio::task::spawn_blocking(move || read(&p)).await??
            );
        }
        transport.shutdown().await?;
        router.shutdown().await?;
    }
    clean(root).await?;
    Ok(())
}
#[tokio::test]
async fn rolling_lost_append_receipt_and_delete_wake_without_blocking_actor(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("rolling-lost-receipt");
    seed_rolling(root.clone()).await?;
    let router = open_rolling(&root, fetch::Limits::default()).await?;
    let mut waiter = Box::pin(router.respond(fetch_request(6, 4, 30000, 1, 10000, &[(0, 10000)])));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    let batch =
        tokio::task::spawn_blocking(|| read(&base().join("4.3.1/log-batch-3.bin"))).await??;
    let mut append = Box::pin(router.respond(produce(&batch, 0)));
    poll_pending(append.as_mut()).await?;
    barrier(&router).await?;
    drop(append);
    let result = tokio::time::timeout(Duration::from_secs(2), waiter).await??;
    assert_eq!(watermark(&result), 5);
    let mut expected = batch;
    expected[..8].copy_from_slice(&4i64.to_be_bytes());
    expected[12..16].copy_from_slice(&0i32.to_be_bytes());
    assert_eq!(records(&result, 6), expected);
    let mut waiter = Box::pin(router.respond(fetch_request(6, 5, 30000, 1, 10000, &[(0, 10000)])));
    poll_pending(waiter.as_mut()).await?;
    barrier(&router).await?;
    router.respond(delete()).await?;
    assert_eq!(
        fetch_error(&tokio::time::timeout(Duration::from_secs(2), waiter).await??),
        3
    );
    router.respond(create()).await?;
    let basic = include_bytes!("fixtures/records/valid-basic.bin");
    router.respond(produce(basic, 0)).await?;
    let fresh = router
        .respond(fetch_request(6, 0, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(watermark(&fresh), 1);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}
#[tokio::test]
async fn rolling_hidden_checkpoint_work_exhausts_request_budget_without_false_miss(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("rolling-scan-budget");
    seed(root.clone(), false, false).await?;
    tokio::task::spawn_blocking({
        let root = root.clone();
        move || -> Result<(), Box<dyn StdError + Send + Sync>> {
            fs::create_dir(root.join("partitions"))?;
            let cfg = produce::Config::new(root.join("partitions"));
            let limits = partitionline_broker::segments::Limits::new(
                10000,
                16,
                3,
                3,
                1 << 30,
                2 * 1024 * 1024,
                64 * 1024 * 1024,
            )?;
            let (mut p, _) = partition::Partition::open_segmented(
                root.join("partitions/00000000000000000000000000000002-0.segments"),
                0,
                cfg.journal_limits,
                cfg.record_limits,
                limits,
            )?;
            for _ in 0..4 {
                p.append(include_bytes!("fixtures/records/valid-basic.bin"))?;
            }
            Ok(())
        }
    })
    .await?
    .map_err(|e| e as Box<dyn StdError>)?;
    let mut store = rolling_store(&root)?;
    store.segment_limits = Some(partitionline_broker::segments::Limits::new(
        10000,
        16,
        3,
        3,
        1 << 30,
        2 * 1024 * 1024,
        64 * 1024 * 1024,
    )?);
    let router = Router::open_with_read_store(
        root.join("catalog.journal"),
        common(),
        store,
        fetch::Limits::new(10000, 1, 1000)?,
    )
    .await?
    .0;
    assert!(matches!(
        router
            .respond(fetch_request(6, 2, 0, 0, 10000, &[(0, 10000)]))
            .await,
        Err(metadata::Error::Fetch(fetch::Error::ScanLimit))
    ));
    let response = router
        .respond(fetch_request(6, 3, 0, 0, 10000, &[(0, 10000)]))
        .await?;
    assert_eq!(watermark(&response), 4);
    assert_eq!(records(&response, 6).len(), 74);
    router.shutdown().await?;
    clean(root).await?;
    Ok(())
}

// Exact actual Apache component payloads and applicable from-offset-zero
// timestamp outcomes, independently generated by SegmentIndexProbe.java.
// Source pin afaf4ea94eb958616445708d2d2f6846250a5e50; actual 4.3.1-run-1.json
// SHA256 a792fd632681ab4620c0b623b96819769caf02c71952817f206261d0cd375458. All three pinned releases and reopens agree.
// Negative component searches and explicit from_offset are not Kafka wire
// ListOffsets cases. Their scope stays with the separate Apache receipt.
const APACHE_ROLLED_BATCHES: [&str; 6] = [
    "000000000000000000000053ffffffff02ba243d3100000000000100000000000003e800000000000003efffffffffffffffffffffffffffff0000000220000000086b6579300c76616c7565300020000e02086b6579310c76616c75653100",
    "000000000000000200000053ffffffff02547b604d00000000000100000000000003eb00000000000003efffffffffffffffffffffffffffff0000000220000000086b6579320c76616c7565320020000802086b6579330c76616c75653300",
    "000000000000000400000053ffffffff020e4ca88200000000000100000000000003e300000000000003f2ffffffffffffffffffffffffffff0000000220000000086b6579340c76616c7565340020001e02086b6579350c76616c75653500",
    "000000000000000600000053ffffffff02984f2aaa00000000000100000000000003f000000000000003f2ffffffffffffffffffffffffffff0000000220000000086b6579360c76616c7565360020000402086b6579370c76616c75653700",
    "000000000000000800000053ffffffff02f8bcae0700000000000100000000000003ee00000000000003f4ffffffffffffffffffffffffffff0000000220000000086b6579380c76616c7565380020000c02086b6579390c76616c75653900",
    "000000000000000a00000057ffffffff026185160000000000000100000000000003f400000000000003f4ffffffffffffffffffffffffffff00000002240000000a6b657931300e76616c7565313000240017020a6b657931310e76616c7565313100",
];
const APACHE_ROLLED_TIMESTAMPS: [(i64, i64, i64); 15] = [
    (0, 1000, 0),
    (994, 1000, 0),
    (995, 1000, 0),
    (999, 1000, 0),
    (1000, 1000, 0),
    (1001, 1007, 1),
    (1003, 1007, 1),
    (1006, 1007, 1),
    (1007, 1007, 1),
    (1008, 1010, 5),
    (1010, 1010, 5),
    (1011, 1012, 9),
    (1012, 1012, 9),
    (1013, -1, -1),
    (9223372036854775807, -1, -1),
];
fn apache_rolled_batches() -> Result<Vec<Vec<u8>>, Box<dyn StdError>> {
    APACHE_ROLLED_BATCHES
        .iter()
        .map(|hex| {
            hex.as_bytes()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| {
                    let digit = |x: u8| match x {
                        b'0'..=b'9' => Ok(x - b'0'),
                        b'a'..=b'f' => Ok(x - b'a' + 10),
                        _ => Err("invalid pinned hex"),
                    };
                    Ok((digit(pair[0])? << 4) | digit(pair[1])?)
                })
                .collect::<Result<Vec<u8>, &str>>()
                .map_err(|e| e.into())
        })
        .collect()
}
fn oracle_rolling_store(root: &Path) -> Result<produce::Config, Box<dyn StdError>> {
    let mut config = produce::Config::new(root.join("partitions"));
    config.journal_limits = partitionline_broker::journal::Limits::new(1024, 8192, 16, 4096)?;
    config.segment_limits = Some(partitionline_broker::segments::Limits::new(
        400,
        8,
        2,
        1,
        1024 * 1024,
        64 * 1024,
        4096,
    )?);
    Ok(config)
}
#[tokio::test]
async fn authentic_apache_rolled_records_match_real_tcp_timestamp_and_whole_batch_seeks(
) -> Result<(), Box<dyn StdError>> {
    let root = scratch("rolling-apache-component-reference");
    seed(root.clone(), false, false).await?;
    let batches = apache_rolled_batches()?;
    let mut assigned = batches.clone();
    for batch in &mut assigned {
        // Produce assigns the known single-node leader epoch outside the CRC.
        batch[12..16].copy_from_slice(&0i32.to_be_bytes());
    }
    let mut observations = Vec::new();
    for round in 0..2 {
        let router = Arc::new(
            Router::open_with_read_store(
                root.join("catalog.journal"),
                common(),
                oracle_rolling_store(&root)?,
                fetch::Limits::default(),
            )
            .await?
            .0,
        );
        let mut transport = Transport::bind(
            ([127, 0, 0, 1], 0).into(),
            transport::Config::default(),
            Arc::clone(&router),
        )
        .await?;
        let mut socket = TcpStream::connect(transport.local_addr()).await?;
        if round == 0 {
            for batch in &batches {
                send(&mut socket, &produce(batch, 0)).await?;
                let response = receive(&mut socket).await?;
                assert_eq!(i16::from_be_bytes(response[23..25].try_into()?), 0);
                let expected = i64::from_be_bytes(batch[..8].try_into()?);
                assert_eq!(i64::from_be_bytes(response[25..33].try_into()?), expected);
            }
        }
        for offset in 0..=12 {
            // A nonzero byte cap below one batch still returns the first whole
            // batch, including the batch containing an interior offset.
            let request = fetch_request(6, offset, 0, 0, 1, &[(0, 1)]);
            send(&mut socket, &request).await?;
            let actual = receive(&mut socket).await?;
            assert_eq!(fetch_error(&actual), 0);
            assert_eq!(watermark(&actual), 12);
            let expected = if offset == 12 {
                &[][..]
            } else {
                &assigned[offset as usize / 2][..]
            };
            assert_eq!(records(&actual, 6), expected, "round{round}/offset{offset}");
            observations.push(format!("{{\"kind\":\"fetch\",\"round\":{round},\"offset\":{offset},\"request_hex\":\"{}\",\"response_hex\":\"{}\"}}", hex(&request), hex(&actual)));
        }
        for &(query, timestamp, offset) in &APACHE_ROLLED_TIMESTAMPS {
            let mut request = fixture("list-offsets-v3-timestamp1003").await?;
            let end = request.len();
            request[end - 8..].copy_from_slice(&query.to_be_bytes());
            send(&mut socket, &request).await?;
            let actual = receive(&mut socket).await?;
            let mut expected = tokio::task::spawn_blocking(|| {
                read(&base().join("4.3.1/list-offsets-v3-timestamp1003.response.bin"))
            })
            .await??;
            let end = expected.len();
            expected[end - 16..end - 8].copy_from_slice(&timestamp.to_be_bytes());
            expected[end - 8..].copy_from_slice(&offset.to_be_bytes());
            assert_eq!(actual, expected, "round{round}/timestamp{query}");
            observations.push(format!("{{\"kind\":\"timestamp\",\"round\":{round},\"query\":{query},\"expected_timestamp\":{timestamp},\"expected_offset\":{offset},\"request_hex\":\"{}\",\"response_hex\":\"{}\"}}", hex(&request), hex(&actual)));
        }
        transport.shutdown().await?;
        router.shutdown().await?;
        if round == 0 {
            let root_copy = root.clone();
            tokio::task::spawn_blocking(move || -> Result<(), Box<dyn StdError + Send + Sync>> {
                let config = oracle_rolling_store(&root_copy)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let (mut partition, recovery) = partition::Partition::open_segmented(
                    root_copy.join("partitions/00000000000000000000000000000002-0.segments"),
                    0,
                    config.journal_limits,
                    config.record_limits,
                    config.segment_limits.unwrap(),
                )?;
                assert_eq!(partition.segment_count(), 3);
                assert_eq!(recovery.next_offset, 12);
                // Explicit owner maintenance, between stopped serving sessions.
                // This is identical generation replacement, not compaction.
                partition.replace_sealed(0)?;
                Ok(())
            })
            .await?
            .map_err(|e| e as Box<dyn StdError>)?;
        }
    }
    if let Some(out) = std::env::var_os("PARTITIONLINE_SEGMENTS_ORACLE_REPORT") {
        let out = PathBuf::from(out);
        let bytes = format!("{{\"schema\":1,\"oracle_source\":\"afaf4ea94eb958616445708d2d2f6846250a5e50\",\"oracle_json_sha256\":\"a792fd632681ab4620c0b623b96819769caf02c71952817f206261d0cd375458\",\"scope\":\"actual TCP ordinary Produce/Fetch/ListOffsets with three rolling segments, identical sealed replacement and restart;15 applicable normal from0 timestamp queries per round;whole containing batch min-one;component negative/from-offset/partial-slice cases excluded\",\"timestamp_cases\":30,\"fetch_cases\":26,\"case_results\":[{}]}}\n", observations.join(",")).into_bytes();
        tokio::task::spawn_blocking(move || write(&out, &bytes)).await??;
    }
    clean(root).await?;
    Ok(())
}
