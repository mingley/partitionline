//! Fingerprint an offline RF1 serving snapshot under the listener's ownership lock.

use partitionline_broker::produce;
use sha2::{Digest, Sha256};
use std::{
    fmt::Write,
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

// A versioned domain and length-delimited relative names make the digest
// independent of copy location and directory iteration order.
const DOMAIN: &[u8] = b"partitionline-rf1-snapshot-sha256-v1\0";

pub(super) fn run(args: &[String]) -> Result<(), String> {
    let mut data = None;
    let mut expect = None;
    for pair in args[1..].chunks(2) {
        match pair {
            [key, value] if key == "--data" && data.is_none() => data = Some(Path::new(value)),
            [key, value] if key == "--expect" && expect.is_none() => {
                if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err("expected a 64-digit SHA-256 value".into());
                }
                expect = Some(value);
            }
            _ => {
                return Err("usage: operator snapshot-checksum --data DIR [--expect SHA256]".into())
            }
        }
    }
    let data = data.ok_or("missing --data")?;
    let digest = fingerprint(data)?;
    if expect.is_some_and(|value| !value.eq_ignore_ascii_case(&digest)) {
        return Err(format!("RF1 snapshot checksum mismatch; observed {digest}"));
    }
    println!("{digest}");
    Ok(())
}

fn regular(path: &Path) -> io::Result<File> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::other("expected a regular file"));
    }
    File::open(path)
}

fn fingerprint(data: &Path) -> Result<String, String> {
    let lock = regular(&data.join("serve.lock")).map_err(|e| format!("serve.lock: {e}"))?;
    lock.try_lock()
        .map_err(|e| format!("stop the RF1 listener before checksumming its data: {e}"))?;
    let identity = data.join("serve.identity");
    let mut identity_bytes = Vec::new();
    regular(&identity)
        .and_then(|f| f.take(513).read_to_end(&mut identity_bytes))
        .map_err(|e| format!("serve.identity: {e}"))?;
    if identity_bytes.len() > 512
        || !identity_bytes.starts_with(b"partitionline-rf1-v1\n")
        || !identity_bytes.ends_with(super::serve::INVENTORY_MARKER)
    {
        return Err("start and stop the RF1 operator once to register its journals".into());
    }
    let partitions = data.join("partitions");
    let files = produce::Config::new(partitions)
        .registered_partition_journals()
        .map_err(|e| format!("partition inventory: {e}"))?;
    let mut digest = Sha256::new();
    digest.update(DOMAIN);
    let mut buffer = [0u8; 32 * 1024];
    for name in ["serve.identity", "catalog.journal"]
        .into_iter()
        .map(String::from)
        .chain(files.iter().map(|name| format!("partitions/{name}")))
    {
        let mut file = regular(&data.join(&name)).map_err(|e| format!("{name}: {e}"))?;
        let size = file.metadata().map_err(|e| format!("{name}: {e}"))?.len();
        if size == 0 {
            return Err(format!("{name} is empty"));
        }
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
        digest.update(size.to_be_bytes());
        let mut total = 0u64;
        loop {
            let read = file.read(&mut buffer).map_err(|e| format!("{name}: {e}"))?;
            if read == 0 {
                break;
            }
            total += read as u64;
            if total > size {
                return Err(format!("{name} changed during checksum"));
            }
            digest.update(&buffer[..read]);
        }
        if total != size {
            return Err(format!("{name} changed during checksum"));
        }
    }
    let mut hex = String::with_capacity(64);
    for byte in digest.finalize() {
        write!(hex, "{byte:02x}").map_err(|e| e.to_string())?;
    }
    Ok(hex)
}
