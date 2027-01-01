//! Process-level ordinary server startup, durable restart and shutdown.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn args(data: &Path, port: u16, cluster: &str) -> Vec<String> {
    vec![
        "serve".into(),
        "--data".into(),
        data.display().to_string(),
        "--listen".into(),
        format!("127.0.0.1:{port}"),
        "--advertise-host".into(),
        "127.0.0.1".into(),
        "--cluster".into(),
        cluster.into(),
        "--broker-id".into(),
        "0".into(),
    ]
}

fn start(data: &Path, port: u16) -> Process {
    start_with(data, port, &[])
}

fn start_with(data: &Path, port: u16, options: &[&str]) -> Process {
    let mut child = Command::new(env!("CARGO_BIN_EXE_operator"))
        .args(args(data, port, "operator-test"))
        .args(["--sync-concurrency", "2"])
        .args(options)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let result = reader.read_line(&mut line).map(|_| line);
        let _ = tx.send(result);
        // Keep the pipe open while the process runs, then drain its final line.
        let mut rest = Vec::new();
        let _ = reader.read_to_end(&mut rest);
    });
    let guard = Process(child);
    let ready = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("server ready timeout")
        .unwrap();
    assert!(
        ready.starts_with(&format!("ready 127.0.0.1:{port} ")),
        "unexpected readiness: {ready:?}"
    );
    guard
}

#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test owns no async executor"
)]
fn stop(mut process: Process) {
    let status = Command::new("kill")
        .args(["-TERM", &process.0.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = process.0.try_wait().unwrap() {
            assert!(status.success(), "server shutdown failed: {status}");
            break;
        }
        assert!(Instant::now() < deadline, "server shutdown timeout");
        thread::sleep(Duration::from_millis(20));
    }
}

#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test owns no async executor"
)]
fn exchange(port: u16, payload: &[u8]) -> Vec<u8> {
    let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
        .write_all(&(payload.len() as i32).to_be_bytes())
        .unwrap();
    socket.write_all(payload).unwrap();
    let mut length = [0; 4];
    socket.read_exact(&mut length).unwrap();
    let length = i32::from_be_bytes(length);
    assert!((0..=1024 * 1024).contains(&length));
    let mut response = vec![0; length as usize];
    socket.read_exact(&mut response).unwrap();
    response
}

fn create_alpha(partitions: i32) -> Vec<u8> {
    create_topics(4, false, &[("alpha", partitions, 0)])
}

fn create_topics(version: i16, validate: bool, topics: &[(&str, i32, i32)]) -> Vec<u8> {
    let mut b = header(19, version);
    b.extend_from_slice(&(topics.len() as i32).to_be_bytes());
    for &(name, partitions, assignments) in topics {
        b.extend_from_slice(&(name.len() as i16).to_be_bytes());
        b.extend_from_slice(name.as_bytes());
        b.extend_from_slice(&partitions.to_be_bytes());
        let replicas: i16 = if assignments == 0 { 1 } else { -1 };
        b.extend_from_slice(&replicas.to_be_bytes());
        b.extend_from_slice(&assignments.to_be_bytes());
        for partition in 0..assignments {
            b.extend_from_slice(&partition.to_be_bytes());
            b.extend_from_slice(&1i32.to_be_bytes());
            b.extend_from_slice(&0i32.to_be_bytes()); // sole replica on broker 0
        }
        b.extend_from_slice(&0i32.to_be_bytes()); // topic configs
    }
    b.extend_from_slice(&60_000i32.to_be_bytes());
    b.push(u8::from(validate));
    b
}

fn header(api: i16, version: i16) -> Vec<u8> {
    let mut request = Vec::new();
    request.extend_from_slice(&api.to_be_bytes());
    request.extend_from_slice(&version.to_be_bytes());
    request.extend_from_slice(&77i32.to_be_bytes());
    request.extend_from_slice(&(-1i16).to_be_bytes());
    request
}

fn assert_api_versions_identity(port: u16, classic: &[u8]) {
    let request = |version, cluster: Option<&str>, node: i32| {
        let mut bytes = header(18, version);
        bytes.extend_from_slice(b"\0\x05test\x03v1"); // header tags, software name and version
        if version >= 5 {
            if let Some(cluster) = cluster {
                bytes.push((cluster.len() + 1) as u8);
                bytes.extend_from_slice(cluster.as_bytes());
            } else {
                bytes.push(0);
            }
            bytes.extend_from_slice(&node.to_be_bytes());
        }
        bytes.push(0); // body tags
        bytes
    };

    // Use the checked v0 profile, with compact count and per-entry tags.
    let mut success = classic[..6].to_vec();
    success.push(9);
    for api in classic[10..].as_chunks::<6>().0 {
        success.extend_from_slice(api);
        success.push(0);
    }
    success.extend_from_slice(&[0; 5]); // throttle and body tags
    let cluster = Some("operator-test");
    assert_eq!(exchange(port, &request(4, None, -1)), success);
    assert_eq!(exchange(port, &request(5, None, -1)), success);
    let matched = request(5, cluster, 0);
    assert_eq!(exchange(port, &matched), success);
    let mut tagged = matched.clone();
    tagged.pop();
    tagged.extend_from_slice(&[1, 23, 2, 0xab, 0xcd]);
    assert_eq!(exchange(port, &tagged), success);

    // Invalid software takes priority over the broker identity mismatch.
    let mut invalid = request(5, cluster, 1);
    invalid[12] = b'_';
    assert_eq!(
        exchange(port, &invalid),
        [0, 0, 0, 77, 0, 42, 1, 0, 0, 0, 0, 0],
    );

    for (id, node, error) in [
        (Some("other"), 0, 129),
        (Some(""), 0, 129),
        (cluster, 1, 129),
        (cluster, -2, 129), // only -1 means absent
        (cluster, -1, 42),
        (None, 0, 42),
    ] {
        assert_eq!(
            exchange(port, &request(5, id, node)),
            [0, 0, 0, 77, 0, error, 1, 0, 0, 0, 0, 0],
            "ApiVersions v5 cluster={id:?} node={node}"
        );
    }

    // Unsupported requests use v0, with only the listener's ApiVersions range.
    assert_eq!(
        exchange(port, &request(6, cluster, 0)),
        [0, 0, 0, 77, 0, 35, 0, 0, 0, 1, 0, 18, 0, 0, 0, 5]
    );
    let legacy = partitionline_broker::protocol::ApiVersionsHandler::default();
    assert_eq!(
        legacy.respond(&matched).unwrap(),
        [0, 0, 0, 77, 0, 35, 0, 0, 0, 1, 0, 18, 0, 0, 0, 4]
    );
}

fn assert_advertised_profile(port: u16) {
    let versions = exchange(port, &header(18, 0));
    assert_eq!(&versions[..4], &77i32.to_be_bytes());
    assert_eq!(&versions[4..6], &0i16.to_be_bytes());
    let count = i32::from_be_bytes(versions[6..10].try_into().unwrap());
    assert_eq!(count, 8);
    assert_eq!(versions.len(), 10 + count as usize * 6);
    let entries: Vec<_> = versions[10..]
        .as_chunks::<6>()
        .0
        .iter()
        .map(|bytes| {
            (
                i16::from_be_bytes(bytes[0..2].try_into().unwrap()),
                i16::from_be_bytes(bytes[2..4].try_into().unwrap()),
                i16::from_be_bytes(bytes[4..6].try_into().unwrap()),
            )
        })
        .collect();
    assert_eq!(
        entries,
        vec![
            (0, 3, 13),
            (1, 4, 6),
            (2, 1, 3),
            (3, 0, 13),
            (18, 0, 5),
            (19, 2, 4),
            (20, 1, 6),
            (60, 0, 2)
        ]
    );
    assert_api_versions_identity(port, &versions);

    let mut metadata_request = header(3, 1);
    metadata_request.extend_from_slice(&(-1i32).to_be_bytes());
    let response = exchange(port, &metadata_request);
    assert_eq!(i32::from_be_bytes(response[4..8].try_into().unwrap()), 1);
    assert_eq!(i32::from_be_bytes(response[8..12].try_into().unwrap()), 0);
    let host_len = i16::from_be_bytes(response[12..14].try_into().unwrap()) as usize;
    assert_eq!(&response[14..14 + host_len], b"127.0.0.1");
    let end = 14 + host_len;
    assert_eq!(
        i32::from_be_bytes(response[end..end + 4].try_into().unwrap()),
        i32::from(port)
    );

    // Check the entire flexible DescribeCluster reply before and after restart.
    for version in 0..=2 {
        let mut request = header(60, version);
        request.extend_from_slice(&[0, u8::from(version != 0)]); // header tags, include ops
        if version >= 1 {
            request.push(1); // broker endpoint
        }
        if version >= 2 {
            request.push(1); // include fenced brokers
        }
        request.push(0); // request tags

        let mut expected = 77i32.to_be_bytes().to_vec();
        expected.extend_from_slice(&[0; 8]); // header tags, throttle, error, null message
        if version >= 1 {
            expected.push(1);
        }
        expected.extend_from_slice(b"\x0eoperator-test");
        expected.extend_from_slice(&0i32.to_be_bytes()); // controller
        expected.push(2); // compact array of one broker
        expected.extend_from_slice(&0i32.to_be_bytes());
        expected.extend_from_slice(b"\x0a127.0.0.1");
        expected.extend_from_slice(&i32::from(port).to_be_bytes());
        expected.push(0); // null rack
        if version >= 2 {
            expected.push(0); // unfenced
        }
        expected.push(0); // broker tags
        let operations = if version == 0 { i32::MIN } else { 8096 };
        expected.extend_from_slice(&operations.to_be_bytes());
        expected.push(0); // response tags
        assert_eq!(
            exchange(port, &request),
            expected,
            "DescribeCluster v{version}"
        );
    }
}

fn checksum(data: &Path, expected: Option<&str>) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_operator"));
    command.args(["snapshot-checksum", "--data"]).arg(data);
    if let Some(expected) = expected {
        command.args(["--expect", expected]);
    }
    command.output().unwrap()
}

fn create_topics_reply(results: &[(&str, i16)], detail: &str) -> Vec<u8> {
    let mut expected = vec![0, 0, 0, 77, 0, 0, 0, 0]; // correlation and throttle
    expected.extend_from_slice(&(results.len() as i32).to_be_bytes());
    for &(name, code) in results {
        expected.extend_from_slice(&(name.len() as i16).to_be_bytes());
        expected.extend_from_slice(name.as_bytes());
        expected.extend_from_slice(&code.to_be_bytes());
        let message = match code {
            0 => {
                expected.extend_from_slice(&(-1i16).to_be_bytes());
                continue;
            }
            17 | 44 => detail,
            36 => "Topic already exists.",
            37 => "Number of partitions was set to an invalid non-positive value.",
            42 if name == "__cluster_metadata" => {
                "Creation of internal topic __cluster_metadata is prohibited."
            }
            42 => "Duplicate topic name.",
            _ => unreachable!(),
        };
        expected.extend_from_slice(&(message.len() as i16).to_be_bytes());
        expected.extend_from_slice(message.as_bytes());
    }
    expected
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test owns no async executor"
)]
fn rf1_create_topics_only_successful_siblings_reserve_names() {
    let data = std::env::temp_dir().join(format!(
        "partitionline-siblings-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    drop(held);
    let process = start(&data, port);
    let catalog = data.join("catalog.journal");
    let empty = fs::read(&catalog).unwrap();
    let mixed = [("a.b", 0, 0), ("a_b", 1, 0)];
    let valid = [("c.d", 1, 0), ("c_d", 1, 0)];
    let collision = "Topic name collides with an existing topic.";
    let check = |version, validate, topics: &[(&str, i32, i32); 2], codes: [i16; 2]| {
        let results = [(topics[0].0, codes[0]), (topics[1].0, codes[1])];
        assert_eq!(
            exchange(port, &create_topics(version, validate, topics)),
            create_topics_reply(&results, collision),
            "CreateTopics v{version} validate_only={validate} topics={topics:?}"
        );
    };
    for version in 2..=4 {
        check(version, true, &mixed, [37, 0]);
        check(version, true, &valid, [0, 17]);
    }
    assert_eq!(fs::read(&catalog).unwrap(), empty);
    check(4, false, &mixed, [37, 0]);
    check(4, false, &valid, [0, 17]);
    stop(process);

    // Only a_b and c.d survived. Retrying must leave the catalog unchanged.
    let persisted = fs::read(&catalog).unwrap();
    let process = start(&data, port);
    for version in 2..=4 {
        check(version, false, &mixed, [17, 36]);
        check(version, false, &valid, [36, 17]);
    }
    stop(process);
    assert_eq!(fs::read(catalog).unwrap(), persisted);
    fs::remove_dir_all(data).unwrap();
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test owns no async executor"
)]
fn rf1_create_topics_checks_the_partition_limit_before_any_mutation() {
    let data = std::env::temp_dir().join(format!(
        "partitionline-create-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    drop(held);
    let process = start(&data, port);
    let catalog = data.join("catalog.journal");
    let empty = fs::read(&catalog).unwrap();
    let check =
        |version, validate, topics: &[(&str, i32, i32)], results: &[(&str, i16)], detail: &str| {
            assert_eq!(
                exchange(port, &create_topics(version, validate, topics)),
                create_topics_reply(results, detail),
                "CreateTopics v{version} validate_only={validate} topics={topics:?}"
            );
        };
    let allowed = &[("alpha", 0), ("bravo", 0)];
    let partition_error = "Excessively large number of partitions per request.";
    let record_error = "Unable to perform excessively large batch operation.";
    let reject = |version, topics: &[(&str, i32, i32)], message| {
        let expected: Vec<_> = topics.iter().map(|(name, _, _)| (*name, 44)).collect();
        for validate in [true, false] {
            check(version, validate, topics, &expected, message);
        }
    };
    for version in 2..=4 {
        // Two topic records leave room for 9,998 partition records.
        let alpha = ("alpha", 6000, 0);
        let assigned = ("bravo", -1, 2);
        check(version, true, &[alpha, ("bravo", 3998, 0)], allowed, "");
        check(version, true, &[("alpha", 9996, 0), assigned], allowed, "");
        reject(version, &[alpha, ("bravo", 3999, 0)], record_error);
        reject(version, &[alpha, ("bravo", 4000, 0)], record_error);
        reject(version, &[("alpha", 9998, 0), assigned], record_error);
        reject(version, &[alpha, ("bravo", 4001, 0)], partition_error);
        reject(version, &[("alpha", 9999, 0), assigned], partition_error);
    }
    let defaulted = ("bravo", -1, 0);
    check(4, true, &[("alpha", 9997, 0), defaulted], allowed, "");
    reject(4, &[("alpha", 9998, 0), defaulted], record_error);
    reject(4, &[("alpha", 10_000, 0), defaulted], partition_error);

    // Removed names count towards neither limit. Both exceptions still echo
    // every original row, including both copies of the duplicated name.
    let mut filtered = [
        ("alpha", 9999, 0),
        ("bravo", 1, 0),
        ("bravo", 1, 0),
        ("__cluster_metadata", 1, 0),
    ];
    check(
        4,
        true,
        &filtered,
        &[("alpha", 0), ("bravo", 42), ("__cluster_metadata", 42)],
        "",
    );
    filtered[0].1 = 10_000;
    reject(4, &filtered, record_error);
    filtered[0].1 = 10_001;
    reject(4, &filtered, partition_error);
    // A rejected topic consumes no metadata records.
    check(
        4,
        true,
        &[("alpha", 9999, 0), ("bad name", 1, 0)],
        &[("alpha", 0), ("bad name", 17)],
        "Invalid topic name.",
    );
    stop(process);
    assert_eq!(fs::read(catalog).unwrap(), empty);
    fs::remove_dir_all(data).unwrap();
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test changes files only after the broker exits"
)]
fn durable_rf1_server_restarts_and_rejects_shared_or_wrong_identity() {
    let name = format!(
        "partitionline-operator-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let data: PathBuf = std::env::temp_dir().join(name);
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    drop(held);
    let process = start(&data, port);
    assert_advertised_profile(port);
    for invalid in ["0", "65"] {
        let result = Command::new(env!("CARGO_BIN_EXE_operator"))
            .args(args(&data, port, "operator-test"))
            .args(["--sync-concurrency", invalid])
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("sync concurrency"));
    }
    let online = checksum(&data, None);
    assert!(!online.status.success());
    assert!(String::from_utf8_lossy(&online.stderr).contains("stop the RF1 listener"));
    let conflicting = Command::new(env!("CARGO_BIN_EXE_operator"))
        .args(args(&data, port, "operator-test"))
        .output()
        .unwrap();
    assert!(!conflicting.status.success());
    assert!(String::from_utf8_lossy(&conflicting.stderr).contains("locked"));

    let create = exchange(port, &create_alpha(2));
    assert_eq!(&create[..4], &77i32.to_be_bytes());
    let name_len = u16::from_be_bytes(create[12..14].try_into().unwrap()) as usize;
    assert_eq!(
        i16::from_be_bytes(create[14 + name_len..16 + name_len].try_into().unwrap()),
        0
    );
    let produce_request = include_bytes!("fixtures/produce/4.1.2/produce-v3-acks1.request.bin");
    let produce = exchange(port, produce_request);
    assert_eq!(i16::from_be_bytes(produce[23..25].try_into().unwrap()), 0);
    let fetch_request = include_bytes!("fixtures/fetch/4.1.2/fetch-v4-offset0.request.bin");
    let before = exchange(port, fetch_request);
    assert!(
        before.len() > 100,
        "fetch did not return the produced batch"
    );
    assert_eq!(i16::from_be_bytes(before[27..29].try_into().unwrap()), 0);
    assert_eq!(i64::from_be_bytes(before[29..37].try_into().unwrap()), 1);
    // The broker assigns the base offset and leader epoch outside the batch's
    // CRC-protected payload. Verify every byte from magic onward survives.
    let protected_batch = &produce_request[71..];
    assert!(before
        .windows(protected_batch.len())
        .any(|part| part == protected_batch));
    stop(process);

    let wrong = Command::new(env!("CARGO_BIN_EXE_operator"))
        .args(args(&data, port, "wrong-cluster"))
        .output()
        .unwrap();
    assert!(!wrong.status.success());
    assert!(String::from_utf8_lossy(&wrong.stderr).contains("identity does not match"));
    let catalog = data.join("catalog.journal");
    let backup = data.join("saved-catalog");
    fs::rename(&catalog, &backup).unwrap();
    // Occupy the port so a regression that accepts the store also exits.
    let occupied = TcpListener::bind(("127.0.0.1", port)).unwrap();
    let missing = Command::new(env!("CARGO_BIN_EXE_operator"))
        .args(args(&data, port, "operator-test"))
        .output()
        .unwrap();
    assert!(!missing.status.success());
    assert!(!catalog.exists(), "startup created a replacement catalog");
    assert!(String::from_utf8_lossy(&missing.stderr).contains("missing catalog.journal"));
    fs::rename(backup, catalog).unwrap();

    let partitions = data.join("partitions");
    let saved = data.join("saved-partitions");
    fs::rename(&partitions, &saved).unwrap();
    let missing = Command::new(env!("CARGO_BIN_EXE_operator"))
        .args(args(&data, port, "operator-test"))
        .output()
        .unwrap();
    assert!(!missing.status.success());
    assert!(!partitions.exists(), "startup recreated missing partitions");
    assert!(String::from_utf8_lossy(&missing.stderr).contains("missing partitions directory"));
    fs::rename(saved, partitions).unwrap();
    let partitions = data.join("partitions");
    let journal = fs::read_dir(&partitions)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "journal"))
        .unwrap();
    let registered = partitions.join(".partition-inventory-v1");
    let identity = data.join("serve.identity");
    let first_snapshot = checksum(&data, None);
    assert!(first_snapshot.status.success(), "{first_snapshot:?}");
    let first_digest = String::from_utf8(first_snapshot.stdout).unwrap();
    let first_digest = first_digest.trim();
    assert_eq!(first_digest.len(), 64);
    let first_journal = fs::read(&journal).unwrap();
    let marked_identity = fs::read(&identity).unwrap();
    let marker = b"partition-inventory-v1\n";
    assert!(marked_identity.ends_with(marker));
    let saved = data.join("saved-one-journal");
    fs::rename(&journal, &saved).unwrap();
    let refused = |message: &str| {
        let result = Command::new(env!("CARGO_BIN_EXE_operator"))
            .args(args(&data, port, "operator-test"))
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(
            String::from_utf8_lossy(&result.stderr).contains(message),
            "{result:?}"
        );
    };
    refused("missing registered partition journal");
    assert!(!journal.exists());
    fs::write(&journal, []).unwrap();
    refused("missing registered partition journal");
    assert_eq!(fs::metadata(&journal).unwrap().len(), 0);
    fs::remove_file(&journal).unwrap();
    fs::rename(saved, &journal).unwrap();
    let registration = registered.join(journal.file_name().unwrap());
    fs::remove_file(&registration).unwrap();
    refused("unregistered partition journal");
    assert!(!registration.exists());
    fs::write(&registration, []).unwrap();
    let catalog = data.join("catalog.journal");
    let saved_catalog = fs::read(&catalog).unwrap();
    fs::write(&catalog, []).unwrap();
    refused("invalid catalog.journal");
    assert_eq!(fs::metadata(&catalog).unwrap().len(), 0);
    fs::write(catalog, saved_catalog).unwrap();
    let saved_inventory = data.join("saved-inventory");
    fs::rename(&registered, &saved_inventory).unwrap();
    refused("missing partition inventory");
    assert!(!registered.exists());
    // A legacy stopped directory has only the original identity and journals.
    // Seed only the partition that actually contains data; alpha-1 is unused.
    fs::write(&identity, marked_identity.strip_suffix(marker).unwrap()).unwrap();
    drop(occupied);

    let mut restarted = start(&data, port);
    assert_advertised_profile(port);
    assert_eq!(fs::read(&identity).unwrap(), marked_identity);
    assert_eq!(fs::read_dir(&registered).unwrap().count(), 1);
    assert_eq!(exchange(port, fetch_request), before);
    let appended = exchange(port, produce_request);
    assert_eq!(i16::from_be_bytes(appended[23..25].try_into().unwrap()), 0);
    assert_eq!(i64::from_be_bytes(appended[25..33].try_into().unwrap()), 1);
    // An acknowledged append survives an abrupt exit and a torn upgrade marker
    // can be finished using the already-durable inventory.
    restarted.0.kill().unwrap();
    let _ = restarted.0.wait().unwrap();
    fs::write(&identity, &marked_identity[..marked_identity.len() - 3]).unwrap();
    let restarted = start(&data, port);
    assert_eq!(fs::read(&identity).unwrap(), marked_identity);
    let fetched = exchange(port, fetch_request);
    assert_eq!(i64::from_be_bytes(fetched[29..37].try_into().unwrap()), 2);
    assert!(fetched
        .windows(protected_batch.len())
        .any(|part| part == protected_batch));
    let appended = exchange(port, produce_request);
    assert_eq!(i64::from_be_bytes(appended[25..33].try_into().unwrap()), 2);
    stop(restarted);
    // Both journal generations replay with the same topic ID; only the
    // snapshot captured outside the data tree distinguishes the older copy.
    let latest = checksum(&data, None);
    assert!(latest.status.success(), "{latest:?}");
    let latest_digest = String::from_utf8(latest.stdout).unwrap();
    let latest_digest = latest_digest.trim();
    assert_ne!(latest_digest, first_digest);
    let latest_journal = fs::read(&journal).unwrap();
    fs::write(&journal, &first_journal).unwrap();
    let mixed = checksum(&data, Some(latest_digest));
    assert!(!mixed.status.success());
    assert!(String::from_utf8_lossy(&mixed.stderr).contains("checksum mismatch"));
    assert!(checksum(&data, Some(first_digest)).status.success());
    fs::write(&journal, &latest_journal).unwrap();
    assert!(checksum(&data, Some(latest_digest)).status.success());
    // Losing both a journal and its registration also changes the digest.
    fs::remove_file(&journal).unwrap();
    fs::remove_file(registered.join(journal.file_name().unwrap())).unwrap();
    let incomplete = checksum(&data, Some(latest_digest));
    assert!(!incomplete.status.success());
    assert!(String::from_utf8_lossy(&incomplete.stderr).contains("checksum mismatch"));
    fs::remove_dir_all(data).unwrap();
}

#[test]
fn rf1_sync_os_survives_a_broker_crash_and_a_clean_stop() {
    let data = std::env::temp_dir().join(format!(
        "partitionline-sync-os-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    drop(held);
    let invalid = Command::new(env!("CARGO_BIN_EXE_operator"))
        .args(args(&data, port, "operator-test"))
        .args(["--sync", "sometimes"])
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("expected --sync always or os"));

    let request = include_bytes!("fixtures/produce/4.1.2/produce-v3-acks1.request.bin");
    let fetch = include_bytes!("fixtures/fetch/4.1.2/fetch-v4-offset0.request.bin");
    let mut process = start_with(&data, port, &["--sync", "os"]);
    let _created = exchange(port, &create_alpha(2));
    for offset in 0..3i64 {
        let reply = exchange(port, request);
        assert_eq!(i16::from_be_bytes(reply[23..25].try_into().unwrap()), 0);
        assert_eq!(
            i64::from_be_bytes(reply[25..33].try_into().unwrap()),
            offset
        );
    }
    process.0.kill().unwrap();
    let _ = process.0.wait().unwrap();

    let process = start_with(&data, port, &["--sync", "os"]);
    let reply = exchange(port, request);
    assert_eq!(i64::from_be_bytes(reply[25..33].try_into().unwrap()), 3);
    stop(process);
    // The setting is not stored, and the files are the same either way.
    let process = start(&data, port);
    let fetched = exchange(port, fetch);
    assert_eq!(i64::from_be_bytes(fetched[29..37].try_into().unwrap()), 4);
    stop(process);
    fs::remove_dir_all(data).unwrap();
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test checks the stopped directory"
)]
fn rf1_store_budget_bounds_first_writes_and_preserves_recovery() {
    let data = std::env::temp_dir().join(format!(
        "partitionline-store-budget-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = occupied.local_addr().unwrap().port();
    let refuse = |options: &[&str], message: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_operator"))
            .args(args(&data, port, "operator-test"))
            .args(options)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(message),
            "{output:?}"
        );
    };
    for invalid in ["0", "4097", "NaN", "18446744073709551616"] {
        refuse(
            &["--max-request-partitions", invalid],
            "--max-request-partitions",
        );
    }
    refuse(
        &[
            "--max-request-partitions",
            "1",
            "--max-request-partitions",
            "2",
        ],
        "duplicate",
    );
    for invalid in ["0", "129", "1025", "NaN", "18446744073709551616"] {
        refuse(&["--max-stores", invalid], "--max-stores");
    }
    refuse(&["--max-stores", "1", "--max-stores", "2"], "duplicate");
    for invalid in ["0", "65537", "NaN"] {
        refuse(&["--max-index-entries", invalid], "--max-index-entries");
    }
    refuse(
        &["--max-stores", "130", "--max-index-entries", "64528"],
        "--max-index-entries",
    );
    assert!(!data.exists());
    drop(occupied);

    // Change only the partition index in Apache's Produce v3 and Fetch v4 requests.
    let append = |partition: i32, error: i16, offset: i64| {
        let mut request = *include_bytes!("fixtures/produce/4.1.2/produce-v3-acks1.request.bin");
        request[47..51].copy_from_slice(&partition.to_be_bytes());
        let response = exchange(port, &request);
        assert_eq!(&response[19..23], &partition.to_be_bytes());
        assert_eq!(
            &response[23..25],
            &error.to_be_bytes(),
            "partition {partition}"
        );
        assert_eq!(&response[25..33], &offset.to_be_bytes());
    };
    let server = start(&data, port);
    let created = exchange(port, &create_alpha(131));
    assert_eq!(&created[19..21], &0i16.to_be_bytes());
    for partition in 0..64 {
        append(partition, 0, 0);
    }
    append(64, 56, -1);
    stop(server);

    let server = start_with(&data, port, &["--max-stores", "128"]);
    append(64, 0, 0);
    stop(server);

    let expanded = ["--max-stores", "130", "--max-index-entries", "64527"];
    let mut server = start_with(&data, port, &expanded);
    for partition in 65..130 {
        append(partition, 0, 0);
    }
    append(130, 56, -1);
    server.0.kill().unwrap();
    server.0.wait().unwrap();
    let snapshot = checksum(&data, None);
    assert!(snapshot.status.success(), "{snapshot:?}");
    let digest = String::from_utf8(snapshot.stdout).unwrap();
    let occupied = TcpListener::bind(("127.0.0.1", port)).unwrap();
    refuse(&[], "--max-stores");
    refuse(&["--max-stores", "128"], "--max-stores");
    assert!(checksum(&data, Some(digest.trim())).status.success());
    drop(occupied);

    let server = start_with(&data, port, &expanded);
    let batch = &include_bytes!("fixtures/produce/4.1.2/produce-v3-acks1.request.bin")[71..];
    for partition in 0i32..130 {
        let mut request = *include_bytes!("fixtures/fetch/4.1.2/fetch-v4-offset0.request.bin");
        request[54..58].copy_from_slice(&partition.to_be_bytes());
        let response = exchange(port, &request);
        assert_eq!(&response[23..27], &partition.to_be_bytes());
        assert_eq!(&response[27..29], &0i16.to_be_bytes());
        assert_eq!(&response[29..37], &1i64.to_be_bytes());
        assert!(response.ends_with(batch), "partition {partition}");
    }
    append(129, 0, 1);
    append(130, 56, -1);
    stop(server);
    let snapshot = checksum(&data, None);
    assert!(snapshot.status.success());
    let digest = String::from_utf8(snapshot.stdout).unwrap();
    let occupied = TcpListener::bind(("127.0.0.1", port)).unwrap();
    refuse(
        &["--max-stores", "130", "--max-index-entries", "1"],
        "IndexBudgetExceeded",
    );
    assert!(checksum(&data, Some(digest.trim())).status.success());
    drop(occupied);
    let server = start_with(&data, port, &expanded);
    append(129, 0, 2);
    stop(server);
    fs::remove_dir_all(data).unwrap();
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test owns no async executor"
)]
fn rf1_kafka_list_offsets_folds_topic_fragments_on_the_wire() {
    let data = std::env::temp_dir().join(format!(
        "partitionline-offsets-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    let invalid = Command::new(env!("CARGO_BIN_EXE_operator"))
        .args(args(&data, port, "operator-test"))
        .args(["--list-offsets-mode", "bad"])
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("--list-offsets-mode"));
    assert!(!data.exists());
    drop(held);

    let process = start_with(&data, port, &["--list-offsets-mode", "kafka"]);
    assert_advertised_profile(port);
    // ListOffsets v3, read committed. Duplicate alpha-0 wins over a missing
    // topic. The other key still gets UNKNOWN_TOPIC_OR_PARTITION.
    let mut request = vec![0, 2, 0, 3, 0, 0, 0, 77, 255, 255];
    request.extend_from_slice(&(-1i32).to_be_bytes());
    request.push(1);
    request.extend_from_slice(&2i32.to_be_bytes());
    for rows in [&[(0i32, -2i64)][..], &[(1, -1), (0, -1)][..]] {
        request.extend_from_slice(b"\x00\x05alpha");
        request.extend_from_slice(&(rows.len() as i32).to_be_bytes());
        for (partition, selector) in rows {
            request.extend_from_slice(&partition.to_be_bytes());
            request.extend_from_slice(&selector.to_be_bytes());
        }
    }
    let mut expected = vec![0, 0, 0, 77, 0, 0, 0, 0, 0, 0, 0, 1];
    expected.extend_from_slice(b"\x00\x05alpha");
    expected.extend_from_slice(&2i32.to_be_bytes());
    for (partition, error) in [(0i32, 42i16), (1, 3)] {
        expected.extend_from_slice(&partition.to_be_bytes());
        expected.extend_from_slice(&error.to_be_bytes());
        expected.extend_from_slice(&(-1i64).to_be_bytes());
        expected.extend_from_slice(&(-1i64).to_be_bytes());
    }
    assert_eq!(exchange(port, &request), expected);
    stop(process);
    fs::remove_dir_all(data).unwrap();
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "This synchronous process test owns no async executor"
)]
fn rf1_request_budget_is_independent_of_stores_and_resets_on_restart() {
    let data = std::env::temp_dir().join(format!(
        "partitionline-request-budget-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let server = start_with(
        &data,
        port,
        &["--max-request-partitions", "4096", "--max-stores", "1"],
    );
    let created = exchange(port, &create_alpha(4096));
    assert_eq!(&created[19..21], &0i16.to_be_bytes());

    // ListOffsets v3 latest on an empty topic needs no partition journals.
    let frames = |count: i32| {
        let mut request = header(2, 3);
        request.extend_from_slice(&(-1i32).to_be_bytes());
        request.push(1);
        request.extend_from_slice(&1i32.to_be_bytes());
        let mut expected = vec![0, 0, 0, 77, 0, 0, 0, 0, 0, 0, 0, 1];
        for frame in [&mut request, &mut expected] {
            frame.extend_from_slice(b"\x00\x05alpha");
            frame.extend_from_slice(&count.to_be_bytes());
        }
        for index in 0..count {
            request.extend_from_slice(&index.to_be_bytes());
            request.extend_from_slice(&(-1i64).to_be_bytes());
            expected.extend_from_slice(&index.to_be_bytes());
            expected.extend_from_slice(&0i16.to_be_bytes());
            expected.extend_from_slice(&(-1i64).to_be_bytes());
            expected.extend_from_slice(&0i64.to_be_bytes());
        }
        (request, expected)
    };
    let (request, expected) = frames(4096);
    assert_eq!(exchange(port, &request), expected);
    stop(server);

    let server = start(&data, port);
    let (over, _) = frames(1025);
    let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
        .write_all(&(over.len() as i32).to_be_bytes())
        .unwrap();
    socket.write_all(&over).unwrap();
    assert_eq!(socket.read(&mut [0u8; 1]).unwrap(), 0);
    let (request, expected) = frames(1024);
    assert_eq!(exchange(port, &request), expected);
    stop(server);
    fs::remove_dir_all(data).unwrap();
}
