//! Standalone ordinary single-node listener. This is not a Kafka cluster.

use partitionline_broker::{catalog, fetch, journal, metadata, produce, quotas, transport};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
};

struct Config {
    list_offsets_mode: fetch::ListOffsetsMode,
    data: PathBuf,
    listen: SocketAddr,
    advertised_host: String,
    advertised_port: u16,
    cluster: String,
    broker_id: i32,
    storage: produce::Config,
    produce_quota: Option<quotas::ProduceQuota>,
}

fn parse(args: &[String]) -> Result<Config, String> {
    let mut options = HashMap::new();
    for pair in args[1..].chunks(2) {
        if pair.len() != 2 {
            return Err("serve options must be name/value pairs".into());
        }
        let name = pair[0].as_str();
        if !matches!(
            name,
            "--data"
                | "--listen"
                | "--advertise-host"
                | "--advertise-port"
                | "--cluster"
                | "--broker-id"
                | "--list-offsets-mode"
                | "--max-request-partitions"
                | "--max-stores"
                | "--max-index-entries"
                | "--sync"
                | "--sync-concurrency"
                | "--produce-quota"
                | "--produce-quota-clients"
        ) {
            return Err(format!("unknown serve option {name}"));
        }
        if options.insert(name, pair[1].as_str()).is_some() {
            return Err(format!("duplicate serve option {name}"));
        }
    }
    let required = |name| {
        options
            .get(name)
            .copied()
            .ok_or_else(|| format!("missing {name}"))
    };
    let data = PathBuf::from(required("--data")?);
    if data.as_os_str().is_empty() {
        return Err("empty data directory".into());
    }
    let listen: SocketAddr = required("--listen")?
        .parse()
        .map_err(|_| "invalid listen address")?;
    if listen.port() == 0 {
        return Err("listen port must be nonzero".into());
    }
    let advertised_host = required("--advertise-host")?.to_owned();
    let advertised_port = options
        .get("--advertise-port")
        .map_or(Ok(listen.port()), |value| {
            value.parse::<u16>().map_err(|_| "invalid advertised port")
        })?;
    if advertised_port == 0 {
        return Err("advertised port must be nonzero".into());
    }
    let cluster = required("--cluster")?.to_owned();
    if cluster.is_empty() || cluster.len() > 255 || !cluster.bytes().all(|b| b.is_ascii_graphic()) {
        return Err("cluster ID must be 1–255 printable ASCII bytes".into());
    }
    let broker_id = options.get("--broker-id").map_or(Ok(0), |value| {
        value.parse::<i32>().map_err(|_| "invalid broker ID")
    })?;
    if broker_id < 0 {
        return Err("broker ID must be nonnegative".into());
    }
    let limit = |name: &str| {
        options
            .get(name)
            .map(|value| {
                value
                    .parse::<usize>()
                    .map_err(|_| format!("invalid {name}"))
            })
            .transpose()
    };
    let mut storage = storage_config(
        data.join("partitions"),
        limit("--max-stores")?,
        limit("--max-index-entries")?,
    )?;
    if let Some(count) = limit("--max-request-partitions")? {
        if !(1..=produce::MAX_REQUEST_PARTITIONS).contains(&count) {
            return Err(format!(
                "--max-request-partitions must be between 1 and {}",
                produce::MAX_REQUEST_PARTITIONS
            ));
        }
        storage.max_partitions = count;
    }
    let sync_concurrency = options
        .get("--sync-concurrency")
        .map(|value| {
            value
                .parse::<usize>()
                .map_err(|_| "invalid sync concurrency")
        })
        .transpose()?;
    if sync_concurrency.is_some_and(|value| !(1..=produce::MAX_SYNC_CONCURRENCY).contains(&value)) {
        return Err("sync concurrency must be between 1 and 64".into());
    }
    if let Some(concurrency) = sync_concurrency {
        storage.max_sync_concurrency = concurrency;
    }
    storage.sync_policy = match options.get("--sync").copied().unwrap_or("always") {
        "always" => produce::SyncPolicy::BeforeAck,
        "os" => produce::SyncPolicy::OperatingSystem,
        _ => return Err("expected --sync always or os".into()),
    };
    let produce_quota = options
        .get("--produce-quota")
        .map(|value| parse_produce_quota(value, options.get("--produce-quota-clients").copied()))
        .transpose()?;
    if produce_quota.is_none() && options.contains_key("--produce-quota-clients") {
        return Err("--produce-quota-clients requires --produce-quota".into());
    }
    let list_offsets_mode = match options
        .get("--list-offsets-mode")
        .copied()
        .unwrap_or("legacy")
    {
        "legacy" => fetch::ListOffsetsMode::Legacy,
        "kafka" => fetch::ListOffsetsMode::Kafka,
        _ => return Err("expected --list-offsets-mode kafka or legacy".into()),
    };
    Ok(Config {
        list_offsets_mode,
        data,
        listen,
        advertised_host,
        advertised_port,
        cluster,
        broker_id,
        storage,
        produce_quota,
    })
}

fn parse_produce_quota(value: &str, clients: Option<&str>) -> Result<quotas::ProduceQuota, String> {
    let (rate, rest) = value
        .split_once(':')
        .ok_or("expected --produce-quota RATE:BURST:MAX_DELAY_MS")?;
    let (burst, delay) = rest
        .split_once(':')
        .ok_or("expected --produce-quota RATE:BURST:MAX_DELAY_MS")?;
    let rate = rate.parse().map_err(|_| "invalid Produce quota rate")?;
    let burst = burst.parse().map_err(|_| "invalid Produce quota burst")?;
    let delay = delay
        .parse()
        .map_err(|_| "invalid Produce quota delay cap")?;
    // Read at most one more ID than the supported maximum.
    let client_ids: Vec<_> = clients
        .into_iter()
        .flat_map(|names| names.split(','))
        .take(257)
        .collect();
    quotas::ProduceQuota::new(rate, burst, delay, &client_ids)
        .map_err(|error| format!("Produce quota: {error}"))
}

// The flat backend charges 1 GiB per file and 64 bytes per index entry.
// Respect the existing 1 TiB file and 512 MiB index limits before opening data.
const MAX_STORES: usize = 1024;
const INDEX_ENTRY_BYTES: usize = 64;
const TOTAL_ENTRIES: usize = (512 << 20) / INDEX_ENTRY_BYTES;

fn storage_config(
    directory: PathBuf,
    stores: Option<usize>,
    entries: Option<usize>,
) -> Result<produce::Config, String> {
    let mut config = produce::Config::new(directory);
    let limits = config.journal_limits;
    let stores = stores.unwrap_or(config.max_stores);
    if !(1..=MAX_STORES).contains(&stores) {
        return Err(format!("--max-stores must be between 1 and {MAX_STORES}"));
    }
    let entries = entries.unwrap_or(limits.max_index_entries());
    let allowed = limits.max_index_entries().min(TOTAL_ENTRIES / stores);
    if !(1..=allowed).contains(&entries) {
        return Err(format!(
            "--max-stores {stores} requires --max-index-entries between 1 and {allowed}"
        ));
    }
    config.journal_limits = journal::Limits::new(
        limits.max_entry_bytes(),
        limits.max_file_bytes(),
        entries,
        limits.max_fetch_bytes(),
    )
    .map_err(|error| format!("journal limits: {error}"))?;
    config.max_stores = stores;
    config.max_disk_bytes = limits.max_file_bytes() * stores as u64;
    config.max_index_bytes = entries * INDEX_ENTRY_BYTES * stores;
    Ok(config)
}

// Offline checks list registrations without opening indexes. Bound the list
// by the widest supported directory, regardless of the last serving options.
pub(super) fn registered_journals(directory: PathBuf) -> Result<Vec<String>, String> {
    storage_config(
        directory,
        Some(MAX_STORES),
        Some(TOTAL_ENTRIES / MAX_STORES),
    )?
    .registered_partition_journals()
    .map_err(|error| format!("partition inventory: {error}"))
}

pub(super) const INVENTORY_MARKER: &[u8] = b"partition-inventory-v1\n";

struct ServeDirectory {
    _lock: File,
    identity: File,
    inventory_marker_len: usize,
    new_catalog: bool,
}

// Keep the exclusive lock until the listener and storage actor have stopped.
fn lock_and_validate_identity(config: &Config) -> Result<ServeDirectory, String> {
    fs::create_dir_all(&config.data).map_err(|error| format!("data directory: {error}"))?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(config.data.join("serve.lock"))
        .map_err(|error| format!("data lock: {error}"))?;
    lock.try_lock()
        .map_err(|error| format!("data directory already in use or cannot be locked: {error}"))?;
    if config.data.join("quorum.identity").exists() {
        return Err("metadata quorum data cannot be opened as an ordinary server".into());
    }
    let catalog_exists = config
        .data
        .join("catalog.journal")
        .try_exists()
        .map_err(|error| format!("catalog lookup: {error}"))?;
    let partitions = config.data.join("partitions");
    let create_partitions = match fs::read_dir(&partitions) {
        Ok(mut entries) => {
            if !catalog_exists
                && entries
                    .next()
                    .transpose()
                    .map_err(|error| format!("partition lookup: {error}"))?
                    .is_some()
            {
                return Err(
                    "missing catalog.journal for existing partitions; restore the matching catalog"
                        .into(),
                );
            }
            false
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if catalog_exists {
                return Err("missing partitions directory for existing catalog.journal; restore the matching partition data".into());
            }
            true
        }
        Err(error) => return Err(format!("partition lookup: {error}")),
    };
    let identity = format!(
        "partitionline-rf1-v1\n{}\n{}\n",
        config.cluster, config.broker_id
    );
    let path = config.data.join("serve.identity");
    if !path.exists() && catalog_exists {
        return Err("existing catalog has no server identity; refusing adoption".into());
    }
    let (file, inventory_marker_len) = match OpenOptions::new()
        .append(true)
        .create_new(true)
        .open(&path)
    {
        Ok(mut file) => {
            file.write_all(identity.as_bytes())
                .map_err(|error| format!("identity write: {error}"))?;
            file.sync_all()
                .map_err(|error| format!("identity sync: {error}"))?;
            (file, 0)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let mut file = OpenOptions::new()
                .read(true)
                .append(true)
                .open(&path)
                .map_err(|error| format!("identity open: {error}"))?;
            let mut actual = Vec::new();
            Read::by_ref(&mut file)
                .take(512)
                .read_to_end(&mut actual)
                .map_err(|error| format!("identity read: {error}"))?;
            let suffix = actual
                .strip_prefix(identity.as_bytes())
                .filter(|suffix| INVENTORY_MARKER.starts_with(suffix))
                .ok_or("data directory cluster or broker identity does not match")?;
            if !suffix.is_empty() && !catalog_exists {
                return Err("missing catalog.journal for registered partitions; restore the matching catalog".into());
            }
            if !suffix.is_empty() {
                let catalog = fs::symlink_metadata(config.data.join("catalog.journal"))
                    .map_err(|error| format!("catalog lookup: {error}"))?;
                if !catalog.is_file() || catalog.len() == 0 {
                    return Err("invalid catalog.journal for registered partitions; restore the matching catalog".into());
                }
            }
            (file, suffix.len())
        }
        Err(error) => return Err(format!("identity open: {error}")),
    };
    // Make the identity and partition directory durable before the router can
    // create the catalog. A restart can then distinguish initialization from
    // reopening a catalog whose partition directory has disappeared.
    if create_partitions {
        fs::create_dir(&partitions).map_err(|error| format!("create partitions: {error}"))?;
    }
    #[cfg(unix)]
    if !catalog_exists {
        File::open(&config.data)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| format!("data directory sync: {error}"))?;
    }
    Ok(ServeDirectory {
        _lock: lock,
        identity: file,
        inventory_marker_len,
        new_catalog: !catalog_exists,
    })
}

pub(super) fn run(args: &[String]) -> Result<(), String> {
    let config = parse(args)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("runtime: {error}"))?;
    runtime.block_on(serve(config))
}

async fn serve(config: Config) -> Result<(), String> {
    // Register signal handlers before opening the listener so an immediate stop
    // can be observed and all opened resources still pass through shutdown.
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|error| format!("SIGINT handler: {error}"))?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|error| format!("SIGTERM handler: {error}"))?;
    let mut directory = lock_and_validate_identity(&config)?;
    let advertised = format!("{}:{}", config.advertised_host, config.advertised_port);
    let router_config = metadata::Config::new(
        config.broker_id,
        config.advertised_host,
        config.advertised_port,
        config.cluster,
    );
    let produce_config = config.storage;
    let catalog_path = config.data.join("catalog.journal");
    if directory.new_catalog {
        // Publish the catalog before the inventory directory exists. A crash
        // during first startup can retry without looking like a lost catalog.
        catalog::Catalog::open(&catalog_path, router_config.catalog_limits)
            .map_err(|error| format!("catalog startup: {error}"))?;
    }
    if directory.inventory_marker_len == 0 {
        produce_config.initialize_partition_inventory()
    } else {
        produce_config.verify_partition_inventory()
    }
    .map_err(|error| match error {
        produce::Error::ResourceLimit => format!(
            "partition inventory exceeds --max-stores {} (maximum {MAX_STORES})",
            produce_config.max_stores
        ),
        error => format!("partition inventory: {error}"),
    })?;
    let (router, recovery) = metadata::Router::open_rf1(
        catalog_path,
        router_config,
        produce_config,
        fetch::Limits::default(),
    )
    .await
    .map_err(|error| match error {
        metadata::Error::Produce(error) => format!("partition recovery: {error}"),
        error => format!("router startup: {error}"),
    })?;
    // Mark the upgrade only after both the catalog and its registered journals
    // recovered. An interrupted append is a prefix we can finish on restart.
    if let Err(error) = directory
        .identity
        .write_all(&INVENTORY_MARKER[directory.inventory_marker_len..])
        .and_then(|()| directory.identity.sync_all())
    {
        let _ = router.shutdown().await;
        return Err(format!("inventory identity sync: {error}"));
    }
    let router = Arc::new(router.with_list_offsets_mode(config.list_offsets_mode));
    let limits = transport::Config::default();
    let listener = match config.produce_quota {
        Some(quota) => {
            transport::Transport::bind_with_produce_quota(
                config.listen,
                limits,
                Arc::clone(&router),
                quota,
            )
            .await
        }
        None => transport::Transport::bind(config.listen, limits, Arc::clone(&router)).await,
    };
    let mut transport = match listener {
        Ok(transport) => transport,
        Err(error) => {
            let shutdown = router.shutdown().await;
            return Err(format!(
                "listener startup: {error}; router shutdown: {shutdown:?}"
            ));
        }
    };
    let ready = {
        let stdout = std::io::stdout();
        let mut output = stdout.lock();
        writeln!(
            output,
            "ready {} advertised={} recovered_entries={} profile=ordinary-rf1",
            transport.local_addr(),
            advertised,
            recovery.recovered_entries
        )
        .and_then(|()| output.flush())
    };
    let signal_result: Result<(), String> = if ready.is_ok() {
        #[cfg(unix)]
        tokio::select! {
            _ = interrupt.recv() => Ok(()),
            _ = terminate.recv() => Ok(()),
        }
        #[cfg(not(unix))]
        tokio::signal::ctrl_c()
            .await
            .map_err(|error| format!("interrupt handler: {error}"))
    } else {
        Ok(())
    };
    // Always join both owners even if one reports a failure.
    let listener = transport.shutdown().await;
    let actor = router.shutdown().await;
    ready.map_err(|error| format!("ready output: {error}"))?;
    let report = listener.map_err(|error| format!("listener shutdown: {error}"))?;
    actor.map_err(|error| format!("router shutdown: {error}"))?;
    signal_result?;
    if report.accepted_connections != report.joined_connections || report.worker_failures != 0 {
        return Err("listener did not join all workers cleanly".into());
    }
    println!(
        "stopped accepted={} joined={} worker_failures={}",
        report.accepted_connections, report.joined_connections, report.worker_failures
    );
    Ok(())
}
