//! Bounded durable partition journal, independent of Kafka batch semantics.
//!
//! This synchronous API performs blocking file I/O and synchronization. Run it
//! on a dedicated storage thread or a bounded blocking executor, never directly
//! on an asynchronous executor. The caller must hold exclusive ownership of the
//! configured file; a process-local guard rejects duplicate live handles, but
//! this foundation does not provide cross-process file locking.
//! On Unix, each open journal and owned reader keeps an extra descriptor to pin
//! its inode. Staged syncs and replacements can temporarily retain more.
//! Opening or staging can fail if the process exhausts its descriptor limit.
//! Paths are trusted configuration and are never derived from topic names.
//!
//! Each nonempty opaque payload carries an explicit positive record count and
//! first logical offset. Headers protect lengths/offsets with CRC32C; another
//! CRC32C protects payload bytes. A successful append has called `sync_data`.
//! Failed write/sync operations poison the handle without advancing its committed
//! offset. Their outcome is ambiguous: a complete entry may appear on recovery.
//! Only an incomplete final entry is repaired, with a reported, synchronized
//! truncation; complete checksum/offset damage fails closed. CRC is corruption
//! detection, not authentication. No Kafka batch validation, replication,
//! transactional visibility, segment retention or production qualification is
//! implied. File-system/hardware synchronization guarantees still apply.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, IoSlice, Read, Seek, SeekFrom, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};

use crate::batch;

const FILE_MAGIC: &[u8; 8] = b"PLJRNL01";
const ENTRY_MAGIC: &[u8; 8] = b"PLENTRY1";
const FILE_HEADER: usize = 24;
pub(crate) const ENTRY_HEADER: usize = 32;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_FETCH_BYTES: usize = 128 * 1024 * 1024;

#[cfg(test)]
fn checkpoint_test_point(phase: &str) {
    if std::env::var("PLB_JOURNAL_CHECKPOINT_CRASH")
        .ok()
        .as_deref()
        == Some(phase)
    {
        std::process::exit(71);
    }
}

#[cfg(test)]
thread_local! {
    static CHECKPOINT_TEST_ERROR: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
    static APPEND_AFTER_SYNC_TEST_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PAIR_RESERVE_TEST_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INDEX_RESERVE_TEST_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STAGED_RESERVE_TEST_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STAGE_RESERVATION_OBSERVATION: std::cell::Cell<Option<(usize, usize, usize, usize)>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn fail_checkpoint_once_at(phase: &'static str) {
    CHECKPOINT_TEST_ERROR.with(|failure| failure.set(Some(phase)));
}

#[cfg(test)]
pub(crate) fn fail_append_once_after_sync() {
    APPEND_AFTER_SYNC_TEST_ERROR.with(|failure| failure.set(true));
}

#[cfg(test)]
pub(crate) fn fail_pair_reserve_once() {
    PAIR_RESERVE_TEST_ERROR.with(|failure| failure.set(true));
}

#[cfg(test)]
fn checkpoint_test_error(phase: &str) -> io::Result<()> {
    CHECKPOINT_TEST_ERROR.with(|failure| {
        if failure.get() == Some(phase) {
            failure.set(None);
            Err(io::Error::other("injected checkpoint failure"))
        } else {
            Ok(())
        }
    })
}

/// Validated entry, total-file, retained-index and owned-fetch limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    max_entry_bytes: usize,
    max_file_bytes: u64,
    max_index_entries: usize,
    max_fetch_bytes: usize,
}

impl Limits {
    /// Configure positive limits: entries up to 64 MiB, files up to 1 TiB,
    /// indexes up to one million entries, and fetch output up to 128 MiB.
    ///
    /// File bytes include all headers; the minimum fits one one-byte entry.
    /// Fetch bytes charge each returned [`Entry`] plus its payload length. Index
    /// and output bounds exclude allocator overhead and caller-retained results.
    pub fn new(
        max_entry_bytes: usize,
        max_file_bytes: u64,
        max_index_entries: usize,
        max_fetch_bytes: usize,
    ) -> Result<Self, Error> {
        if !(1..=MAX_BYTES).contains(&max_entry_bytes)
            || !((FILE_HEADER + ENTRY_HEADER + 1) as u64..=1 << 40).contains(&max_file_bytes)
            || !(1..=1_000_000).contains(&max_index_entries)
            || !(size_of::<Entry>() + 1..=MAX_FETCH_BYTES).contains(&max_fetch_bytes)
        {
            return Err(Error::InvalidLimits);
        }
        Ok(Self {
            max_entry_bytes,
            max_file_bytes,
            max_index_entries,
            max_fetch_bytes,
        })
    }

    /// Maximum opaque payload bytes per entry.
    pub fn max_entry_bytes(self) -> usize {
        self.max_entry_bytes
    }
    /// Maximum complete file bytes, including headers.
    pub fn max_file_bytes(self) -> u64 {
        self.max_file_bytes
    }
    /// Maximum number of retained offset-index entries.
    pub fn max_index_entries(self) -> usize {
        self.max_index_entries
    }
    /// Maximum charged owned output bytes per fetch call.
    pub fn max_fetch_bytes(self) -> usize {
        self.max_fetch_bytes
    }
}

impl Default for Limits {
    /// One MiB entries, one GiB file, 65,536 index entries and 16 MiB fetch output.
    fn default() -> Self {
        Self {
            max_entry_bytes: 1024 * 1024,
            max_file_bytes: 1 << 30,
            max_index_entries: 65_536,
            max_fetch_bytes: 16 * 1024 * 1024,
        }
    }
}

/// The damaged part of a checksummed journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Corruption {
    /// Missing, damaged or unsupported file header.
    FileHeader,
    /// Bad entry magic or header checksum.
    EntryHeader,
    /// Zero or otherwise invalid payload length.
    Length,
    /// Zero logical record count.
    RecordCount,
    /// Nonmonotonic, mismatched or overflowing logical offsets.
    Offset,
    /// A complete payload's checksum differs from the protected header.
    PayloadChecksum,
    /// A valid later entry header occurs inside a supposedly incomplete tail.
    InteriorTail,
}

/// Structured journal failure; no payload or configured path is included.
#[derive(Debug)]
pub enum Error {
    /// Invalid/nonpositive limit configuration.
    InvalidLimits,
    /// Empty payload or zero record count supplied for append.
    InvalidEntry,
    /// An entry exceeds the configured payload bound.
    EntryTooLarge,
    /// An existing or prospective file exceeds its configured byte bound.
    FileBudgetExceeded,
    /// Retained entries would exceed the configured offset-index bound.
    IndexBudgetExceeded,
    /// The first selected entry cannot fit the fetch's charged output budget.
    FetchBudgetExceeded,
    /// A fetch limit is zero or exceeds the journal's configured maximum.
    InvalidFetchLimits,
    /// Advancing a logical offset would overflow `u64`.
    OffsetOverflow,
    /// The persisted base offset differs from the caller's selected partition.
    BaseOffsetMismatch,
    /// Fetch starts before this journal's base offset.
    OffsetBeforeBase,
    /// An I/O or integrity failure requires reopening before further operations.
    Poisoned,
    /// File length changed outside the exclusive journal handle.
    ChangedFile,
    /// Bounded index, tail-inspection or output reservation failed.
    AllocationFailed,
    /// This process already owns a live journal for the same path/file identity.
    AlreadyOpen,
    /// Process-local ownership state became unavailable after a panic.
    OwnershipUnavailable,
    /// Corruption is never converted into a successful recovery.
    Corrupt {
        /// File byte offset of the damaged header/entry.
        byte_offset: u64,
        /// Kind of damage.
        kind: Corruption,
    },
    /// File I/O or synchronization failed.
    Io(io::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "journal I/O: {error}"),
            other => write!(f, "journal: {other:?}"),
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}
impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Successful recovery, including any durable repair of an incomplete tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Recovery {
    /// Length observed before recovery or initialization.
    pub original_file_bytes: u64,
    /// Length after initialization/recovery.
    pub recovered_file_bytes: u64,
    /// Number of valid, indexed entries.
    pub recovered_entries: usize,
    /// Bytes removed from a demonstrably incomplete final entry.
    pub truncated_bytes: u64,
    /// Next logical offset after the recovered entries.
    pub next_offset: u64,
    /// Whether an empty file was initialized with a synchronized file header.
    pub initialized: bool,
}

/// Result of an append whose bytes have been synchronized successfully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Append {
    /// First logical offset assigned to this payload.
    pub first_offset: u64,
    /// Explicit record count persisted with the payload.
    pub record_count: u32,
    /// Next logical offset, using checked addition of the record count.
    pub next_offset: u64,
    /// Complete synchronized file length after this append.
    pub file_bytes: u64,
}

/// An entire opaque stored payload and its logical record range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// First logical record offset in the payload.
    pub first_offset: u64,
    /// Number of logical records declared by the caller.
    pub record_count: u32,
    /// Owned bytes; this foundation does not parse individual records.
    pub payload: Vec<u8>,
}

/// One fetched payload already appended to the caller's buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PayloadView {
    /// First logical record offset in the payload.
    pub first_offset: u64,
    /// Number of logical records declared by the caller.
    pub record_count: u32,
    /// Payload bytes appended to the destination.
    pub len: usize,
}

/// Scratch for consecutive reads from one flat partition in a single Fetch.
/// Only complete indexed entries that fit the caller's remaining budgets are
/// coalesced. A single large entry goes directly into the response as usual.
#[derive(Default)]
pub(crate) struct FetchWindow {
    bytes: Vec<u8>,
    position: u64,
    next_index: usize,
}

struct PlannedEntry {
    /// First payload byte in the file.
    position: u64,
    len: usize,
    checksum: u32,
}

/// Committed entries to read later, without the journal.
pub(crate) struct PlannedRead {
    file: SyncFile,
    entries: Vec<PlannedEntry>,
    /// Payload bytes the read produces.
    pub(crate) bytes: usize,
}

impl PlannedRead {
    /// A smaller read is cheaper in place than on another thread.
    #[cfg(unix)]
    const MIN_BYTES: usize = 32 * 1024;
    /// Entries below this size are read together.
    const SMALL_ENTRY: usize = 16 * 1024;
    /// Most file bytes read together.
    const MAX_SPAN: usize = 256 * 1024;

    pub(crate) fn entry_count(&self) -> usize {
        self.entries.len()
    }

    /// Bytes `dest` needs in [`Self::read`]: entry headers between payloads
    /// are read with them, then overwritten.
    pub(crate) fn room(&self) -> usize {
        self.bytes + self.entries.len() * ENTRY_HEADER
    }

    /// Read every payload to the start of `dest`, one after another.
    ///
    /// Each payload must match the checksum the index has held since its
    /// records were validated. Any failure returns false.
    pub(crate) fn read(&self, dest: &mut [u8]) -> bool {
        let mut rest = self.entries.as_slice();
        let mut at = 0;
        while let Some(first) = rest.first() {
            let mut span = first.len;
            let mut count = 1;
            while let Some(entry) = rest.get(count) {
                let joined = span + ENTRY_HEADER + entry.len;
                if first.len.max(entry.len) > Self::SMALL_ENTRY
                    || entry.position != first.position + (span + ENTRY_HEADER) as u64
                    || joined > Self::MAX_SPAN
                {
                    break;
                }
                span = joined;
                count += 1;
            }
            let Some(bytes) = dest.get_mut(at..at + span) else {
                return false;
            };
            if self.file.read_exact_at(bytes, first.position).is_err() {
                return false;
            }
            let (group, later) = rest.split_at(count);
            let mut from = at;
            for entry in group {
                let end = from + entry.len;
                if crate::crc::hash(&dest[from..end]) != entry.checksum {
                    return false;
                }
                if from != at {
                    dest.copy_within(from..end, at);
                }
                at += entry.len;
                from = end + ENTRY_HEADER;
            }
            rest = later;
        }
        at == self.bytes
    }
}

pub(crate) struct ReadAhead<'a> {
    window: &'a mut FetchWindow,
    payload_bytes: usize,
    entries: usize,
}

impl FetchWindow {
    pub(crate) fn bounded(&mut self, payload_bytes: usize, entries: usize) -> ReadAhead<'_> {
        ReadAhead {
            window: self,
            payload_bytes,
            entries,
        }
    }

    fn entry(&self, index: &Index) -> Option<&[u8]> {
        let at = usize::try_from(index.position.checked_sub(self.position)?).ok()?;
        let len = ENTRY_HEADER + index.payload_len as usize;
        self.bytes.get(at..at.checked_add(len)?)
    }
}

/// Exclusive, synchronous file-backed partition journal.
pub struct Journal {
    inner: Engine<File>,
    _ownership: ownership::Guard,
    path: PathBuf,
    replica_header: bool,
}

// The rolled backend shares this parser rather than retaining a dense Journal
// index for every sealed file. These interfaces are intentionally crate-private;
// Journal::open and its recovery/append contract are unchanged.
pub(crate) use ownership::SyncFile;

pub(crate) struct DirectoryOwnership(ownership::Guard);
impl DirectoryOwnership {
    pub(crate) fn acquire(path: &Path) -> Result<Self, Error> {
        Ok(Self(ownership::Guard::acquire(path)?))
    }
    pub(crate) fn identify(&mut self, file: &File) -> Result<(), Error> {
        self.0.identify(file)
    }
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn pinned_identity(&self) -> Result<(u64, u64, u64), Error> {
        self.0.pinned_identity()
    }
}

pub(crate) struct CheckedCursor {
    file: File,
    _ownership: ownership::Guard,
    limits: Limits,
    bytes: u64,
    position: u64,
    next_offset: u64,
    fingerprint: u32,
    /// The file length matched `bytes` for this cursor.
    length_ok: bool,
}
impl CheckedCursor {
    pub(crate) fn open(path: &Path, base: u64, limits: Limits) -> Result<Self, Error> {
        if !std::fs::symlink_metadata(path)?.file_type().is_file() {
            return Err(Error::ChangedFile);
        }
        let mut ownership = ownership::Guard::acquire(path)?;
        let mut file = OpenOptions::new().read(true).open(path)?;
        ownership.identify(&file)?;
        let bytes = file.metadata()?.len();
        if bytes > limits.max_file_bytes {
            return Err(Error::FileBudgetExceeded);
        }
        if bytes < FILE_HEADER as u64 {
            return Err(corrupt(0, Corruption::FileHeader));
        }
        let mut header = [0; FILE_HEADER];
        require_read(&mut file, &mut header)?;
        if &header[..8] != FILE_MAGIC
            || header[16..20] != [0; 4]
            || crc32c::crc32c(&header[..20]) != u32_at(&header, 20)
        {
            return Err(corrupt(0, Corruption::FileHeader));
        }
        if u64_at(&header, 8) != base {
            return Err(Error::BaseOffsetMismatch);
        }
        Ok(Self {
            file,
            _ownership: ownership,
            limits,
            bytes,
            position: FILE_HEADER as u64,
            next_offset: base,
            fingerprint: crc32c::crc32c(&header),
            length_ok: false,
        })
    }
    pub(crate) fn seek(&mut self, position: u64, offset: u64) -> Result<(), Error> {
        if position < FILE_HEADER as u64 || position > self.bytes {
            return Err(corrupt(position, Corruption::Offset));
        }
        self.file.seek(SeekFrom::Start(position))?;
        self.position = position;
        self.next_offset = offset;
        Ok(())
    }
    pub(crate) fn next_into(
        &mut self,
        max_bytes: usize,
        dest: &mut Vec<u8>,
    ) -> Result<Option<(u64, PayloadView)>, Error> {
        if !self.length_ok {
            if self.file.metadata()?.len() != self.bytes {
                return Err(Error::ChangedFile);
            }
            self.length_ok = true;
        }
        if self.position == self.bytes {
            return Ok(None);
        }
        let position = self.position;
        if self.bytes - position < ENTRY_HEADER as u64 {
            return Err(corrupt(position, Corruption::EntryHeader));
        }
        let mut header = [0; ENTRY_HEADER];
        require_read(&mut self.file, &mut header)?;
        let index = parse_header(&header, self.next_offset, position, self.limits)?;
        let end = position
            .checked_add(ENTRY_HEADER as u64 + u64::from(index.payload_len))
            .ok_or(Error::FileBudgetExceeded)?;
        if end > self.bytes {
            return Err(corrupt(position, Corruption::Length));
        }
        let charged = size_of::<Entry>()
            .checked_add(index.payload_len as usize)
            .ok_or(Error::FetchBudgetExceeded)?;
        if charged > max_bytes || charged > self.limits.max_fetch_bytes {
            return Err(Error::FetchBudgetExceeded);
        }
        let mark = dest.len();
        if let Err(error) = read_exact_into(&mut self.file, dest, index.payload_len as usize) {
            dest.truncate(mark);
            return Err(error);
        }
        let Some(payload_crc) = dest.get(mark..).map(crate::crc::hash) else {
            dest.truncate(mark);
            return Err(corrupt(position, Corruption::PayloadChecksum));
        };
        if payload_crc != index.checksum {
            dest.truncate(mark);
            return Err(corrupt(position, Corruption::PayloadChecksum));
        }
        let payload_len = dest.len().saturating_sub(mark);
        self.fingerprint = extend_fingerprint(self.fingerprint, &header, payload_crc, payload_len);
        self.position = end;
        self.next_offset = index.next_offset;
        Ok(Some((
            position,
            PayloadView {
                first_offset: index.first_offset,
                record_count: index.record_count,
                len: index.payload_len as usize,
            },
        )))
    }
    pub(crate) fn file_bytes(&self) -> u64 {
        self.bytes
    }
    pub(crate) fn next_offset(&self) -> u64 {
        self.next_offset
    }
    pub(crate) fn fingerprint(&self) -> u32 {
        self.fingerprint
    }
    pub(crate) fn synchronize(&self) -> Result<(), Error> {
        self.file.sync_data()?;
        Ok(())
    }
}

impl Journal {
    /// Open/create a caller-selected path and recover its committed entry index.
    ///
    /// `base_offset` must match the protected file header on reopening. Empty
    /// files get a synchronized header; a damaged/partial file header fails
    /// closed. The parent directory is synchronized before success, so the
    /// configured filesystem must support opening/synchronizing directories.
    /// Only an incomplete final entry can be truncated. Every recovered file is
    /// synchronized before success, including complete entries left by a failed
    /// or unconfirmed prior append; directory synchronization follows that.
    pub fn open(
        path: impl AsRef<Path>,
        base_offset: u64,
        limits: Limits,
    ) -> Result<(Self, Recovery), Error> {
        Self::open_with_header(path.as_ref(), base_offset, limits, false)
    }

    // Replica epochs use the protected header's formerly reserved bytes.
    // Normal Journal readers intentionally continue to reject that format.
    pub(crate) fn open_replica(
        path: impl AsRef<Path>,
        base_offset: u64,
        limits: Limits,
    ) -> Result<(Self, Recovery), Error> {
        Self::open_with_header(path.as_ref(), base_offset, limits, true)
    }

    fn open_with_header(
        path: &Path,
        base_offset: u64,
        limits: Limits,
        replica_header: bool,
    ) -> Result<(Self, Recovery), Error> {
        let mut ownership = ownership::Guard::acquire(path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        ownership.identify(&file)?;
        let (inner, recovery) =
            Engine::recover_with_header(file, base_offset, limits, replica_header)?;
        let resolved = std::fs::canonicalize(path)?;
        let parent = resolved
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)?.sync_all()?;
        Ok((
            Self {
                inner,
                _ownership: ownership,
                path: resolved,
                replica_header,
            },
            recovery,
        ))
    }

    /// Re-read the synchronized journal in file order with a single payload buffer.
    /// Returning the handle only after the caller accepts every entry keeps a
    /// partially validated partition from being opened for append or Fetch.
    pub(crate) fn validate_recovered_entries<E: From<Error>>(
        mut self,
        mut validate: impl FnMut(&Entry) -> Result<(), E>,
    ) -> Result<Self, E> {
        let log = &mut self.inner;
        if log.index.is_empty() {
            return Ok(self);
        }
        if log.storage.byte_len().map_err(Error::from)? != log.file_bytes {
            return Err(Error::ChangedFile.into());
        }
        log.seek_index(FILE_HEADER as u64)?;
        let mut reader = BufReader::new(&mut log.storage);
        let mut entry = Entry {
            first_offset: 0,
            record_count: 0,
            payload: Vec::new(),
        };
        for index in &log.index {
            entry.payload.clear();
            read_indexed_entry(&mut reader, index, log.limits, &mut entry.payload)?;
            entry.first_offset = index.first_offset;
            entry.record_count = index.record_count;
            validate(&entry)?;
        }
        if log.storage.byte_len().map_err(Error::from)? != log.file_bytes {
            return Err(Error::ChangedFile.into());
        }
        log.read_pos = Some(log.file_bytes);
        Ok(self)
    }

    pub(crate) fn replica_epoch(&self) -> Option<i32> {
        self.inner.header_epoch
    }

    // Copy the journal's protected entries unchanged while raising only its
    // header fence. Atomic replacement costs O(file bytes) per epoch change,
    // but consumes no additional payload, index or configured file capacity.
    // `<path>.epoch.tmp` is reserved; temporary disk space is still required.
    pub(crate) fn persist_replica_epoch(&mut self, epoch: i32) -> Result<(), Error> {
        self.inner.check_alive()?;
        if !self.replica_header
            || epoch < 0
            || self.inner.header_epoch.is_some_and(|old| epoch < old)
        {
            return Err(Error::InvalidEntry);
        }
        if self.inner.header_epoch == Some(epoch) {
            return Ok(());
        }
        if !self.inner.staged.is_empty() {
            return Err(Error::InvalidEntry);
        }
        let source_metadata = match self.inner.storage.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                self.inner.poisoned = true;
                return Err(error.into());
            }
        };
        if source_metadata.len() != self.inner.file_bytes {
            self.inner.poisoned = true;
            return Err(Error::ChangedFile);
        }
        let mut name = self
            .path
            .file_name()
            .ok_or(Error::ChangedFile)?
            .to_os_string();
        name.push(".epoch.tmp");
        let tmp = self.path.with_file_name(name);
        let mut owner = ownership::Guard::acquire(&tmp)?;
        match std::fs::symlink_metadata(&tmp) {
            Ok(metadata) if metadata.file_type().is_file() => {
                let stale = File::open(&tmp)?;
                owner.identify(&stale)?;
                std::fs::remove_file(&tmp)?;
                drop(stale);
                owner.release_inode();
            }
            Ok(_) => return Err(Error::ChangedFile),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        owner.identify(&file)?;
        file.set_permissions(source_metadata.permissions())?;
        // Persist access permissions before any private bytes can reach disk.
        #[cfg(test)]
        let synchronized =
            checkpoint_test_error("epoch-permissions-sync").and_then(|()| file.sync_all());
        #[cfg(not(test))]
        let synchronized = file.sync_all();
        synchronized?;
        let header = replica_file_header(self.inner.base_offset, epoch)?;
        file.write_all(&header)?;
        // try_clone shares a cursor on some platforms. Invalidate the cached
        // read position before touching either handle, including on failure.
        self.inner.read_pos = None;
        self.inner.length_ok = false;
        let mut source = self.inner.storage.try_clone()?;
        if let Err(error) = source.seek(SeekFrom::Start(0)) {
            self.inner.poisoned = true;
            return Err(error.into());
        }
        let expected_header = match self.inner.header_epoch {
            Some(previous) => replica_file_header(self.inner.base_offset, previous)?,
            None => file_header(self.inner.base_offset),
        };
        let mut observed_header = [0u8; FILE_HEADER];
        if let Err(error) = source.read_exact(&mut observed_header) {
            self.inner.poisoned = true;
            return Err(error.into());
        }
        if observed_header != expected_header {
            self.inner.poisoned = true;
            return Err(corrupt(0, Corruption::FileHeader));
        }
        let mut remaining = self.inner.file_bytes - FILE_HEADER as u64;
        let mut buffer = [0u8; 8192];
        while remaining > 0 {
            let len = usize::try_from(remaining.min(buffer.len() as u64))
                .map_err(|_| Error::ChangedFile)?;
            if let Err(error) = source.read_exact(&mut buffer[..len]) {
                self.inner.poisoned = true;
                return Err(error.into());
            }
            file.write_all(&buffer[..len])?;
            remaining -= len as u64;
        }
        let final_length = match source.metadata() {
            Ok(metadata) => metadata.len(),
            Err(error) => {
                self.inner.poisoned = true;
                return Err(error.into());
            }
        };
        if final_length != self.inner.file_bytes {
            self.inner.poisoned = true;
            return Err(Error::ChangedFile);
        }
        drop(source);
        // Recovery validates every copied header and payload, builds the new
        // bounded index, and synchronizes the complete replacement file.
        let (mut replacement, _) = match Engine::recover_with_header(
            file,
            self.inner.base_offset,
            self.inner.limits,
            true,
        ) {
            Ok(recovered) => recovered,
            Err(error) => {
                // The source bytes were copied unchanged. Format/integrity
                // errors identify a source we can no longer safely append to;
                // temporary-file allocation or I/O preparation errors do not.
                if !matches!(&error, Error::AllocationFailed | Error::Io(_)) {
                    self.inner.poisoned = true;
                }
                return Err(error);
            }
        };
        // Preserve an explicit pre-reservation for the caller's following
        // appends. Rebuilding the index must not silently discard that guard.
        if replacement.index.capacity() < self.inner.index.capacity() {
            replacement
                .index
                .try_reserve_exact(
                    self.inner
                        .index
                        .capacity()
                        .saturating_sub(replacement.index.len()),
                )
                .map_err(|_| Error::AllocationFailed)?;
        }
        if replacement.file_bytes != self.inner.file_bytes
            || replacement.next_offset != self.inner.next_offset
            || replacement.index != self.inner.index
            || replacement.header_epoch != Some(epoch)
        {
            self.inner.poisoned = true;
            return Err(Error::ChangedFile);
        }
        // Writing can clear set-ID bits; restore the source mode before sync.
        replacement
            .storage
            .set_permissions(source_metadata.permissions())?;
        #[cfg(test)]
        let synchronized =
            checkpoint_test_error("epoch-sync").and_then(|()| replacement.storage.sync_all());
        #[cfg(not(test))]
        let synchronized = replacement.storage.sync_all();
        synchronized?;
        #[cfg(test)]
        checkpoint_test_point("epoch-prepared");
        #[cfg(test)]
        checkpoint_test_error("epoch-prepared")?;
        let published = std::fs::rename(&tmp, &self.path);
        #[cfg(test)]
        let published = published.and_then(|()| checkpoint_test_error("epoch-rename"));
        if let Err(error) = published {
            self.inner.poisoned = true;
            return Err(error.into());
        }
        #[cfg(test)]
        checkpoint_test_point("epoch-renamed");
        let retired = match self._ownership.adopt_replacement(&mut owner) {
            Ok(retired) => retired,
            Err(error) => {
                self.inner.poisoned = true;
                return Err(error);
            }
        };
        self.inner = replacement;
        drop(retired);
        let parent = self.path.parent().ok_or(Error::ChangedFile)?;
        #[cfg(test)]
        let synchronized = checkpoint_test_error("epoch-renamed")
            .and_then(|()| File::open(parent).and_then(|directory| directory.sync_all()));
        #[cfg(not(test))]
        let synchronized = File::open(parent).and_then(|directory| directory.sync_all());
        if let Err(error) = synchronized {
            self.inner.poisoned = true;
            return Err(error.into());
        }
        #[cfg(test)]
        checkpoint_test_point("epoch-synced");
        Ok(())
    }

    /// Append a nonempty opaque payload, synchronize data, then advance offsets.
    ///
    /// A failed write/synchronization poisons this handle. Reopen to establish
    /// whether the failed operation left a complete entry or an incomplete tail.
    pub fn append(&mut self, record_count: u32, payload: &[u8]) -> Result<Append, Error> {
        let result = self.inner.append(record_count, payload);
        #[cfg(test)]
        if result.is_ok() && APPEND_AFTER_SYNC_TEST_ERROR.with(|failure| failure.replace(false)) {
            self.inner.poisoned = true;
            return Err(io::Error::other("injected failure after append sync").into());
        }
        result
    }

    // The coordinator snapshots its entire state in each record. Roll it over
    // before either the index or file limit prevents the next append.
    pub(crate) fn can_append_snapshot(&self, payload_len: usize) -> bool {
        payload_len <= self.inner.limits.max_entry_bytes
            && self.inner.index.len() < self.inner.limits.max_index_entries
            && self
                .inner
                .file_bytes
                .checked_add(ENTRY_HEADER as u64)
                .and_then(|size| size.checked_add(payload_len as u64))
                .is_some_and(|size| size <= self.inner.limits.max_file_bytes)
    }

    // Check two sequential unstaged appends as one admission decision. No I/O
    // or reservation occurs; callers still handle allocation and sync errors.
    pub(crate) fn can_append_pair(&self, first: usize, second: usize) -> bool {
        first > 0
            && second > 0
            && first <= self.inner.limits.max_entry_bytes
            && second <= self.inner.limits.max_entry_bytes
            && self
                .inner
                .index
                .len()
                .checked_add(2)
                .is_some_and(|count| count <= self.inner.limits.max_index_entries)
            && self.inner.next_offset.checked_add(2).is_some()
            && self
                .inner
                .file_bytes
                .checked_add(2 * ENTRY_HEADER as u64)
                .and_then(|bytes| bytes.checked_add(first as u64))
                .and_then(|bytes| bytes.checked_add(second as u64))
                .is_some_and(|bytes| bytes <= self.inner.limits.max_file_bytes)
    }

    // Reserve index entries before a two-entry transition. This is not
    // atomic publication: I/O failure or process exit can still occur after
    // the first entry has been synchronized.
    pub(crate) fn reserve_append_pair(&mut self) -> Result<(), Error> {
        #[cfg(test)]
        if PAIR_RESERVE_TEST_ERROR.with(|failure| failure.replace(false)) {
            return Err(Error::AllocationFailed);
        }
        self.inner
            .index
            .try_reserve_exact(2)
            .map_err(|_| Error::AllocationFailed)
    }

    // True only if a one-record snapshot can fit an otherwise empty journal.
    pub(crate) fn snapshot_fits(&self, payload_len: usize) -> bool {
        payload_len > 0
            && payload_len <= self.inner.limits.max_entry_bytes
            && (FILE_HEADER as u64)
                .checked_add(ENTRY_HEADER as u64)
                .and_then(|size| size.checked_add(payload_len as u64))
                .is_some_and(|size| size <= self.inner.limits.max_file_bytes)
    }

    // Publish a complete, synchronized one-record image with an atomic rename.
    // The adjacent `<journal>.checkpoint.tmp` name is reserved for this use.
    // External writers must still obey Journal's exclusive ownership contract.
    pub(crate) fn replace_with_snapshot(&mut self, payload: &[u8]) -> Result<(), Error> {
        self.inner.check_alive()?;
        if self.replica_header {
            return Err(Error::InvalidEntry);
        }
        if self.inner.base_offset != 0 {
            return Err(Error::BaseOffsetMismatch);
        }
        if !self.inner.staged.is_empty() {
            self.inner.poisoned = true;
            return Err(Error::Poisoned);
        }
        if payload.is_empty() || payload.len() > self.inner.limits.max_entry_bytes {
            return Err(Error::EntryTooLarge);
        }
        if (FILE_HEADER as u64)
            .checked_add(ENTRY_HEADER as u64)
            .and_then(|size| size.checked_add(payload.len() as u64))
            .is_none_or(|size| size > self.inner.limits.max_file_bytes)
        {
            return Err(Error::FileBudgetExceeded);
        }
        let permissions = self.inner.storage.metadata()?.permissions();
        let mut name = self
            .path
            .file_name()
            .ok_or(Error::ChangedFile)?
            .to_os_string();
        name.push(".checkpoint.tmp");
        let tmp = self.path.with_file_name(name);
        let mut owner = ownership::Guard::acquire(&tmp)?;
        match std::fs::symlink_metadata(&tmp) {
            Ok(metadata) if metadata.file_type().is_file() => {
                // A stale name can be a hard link to a different open journal.
                // Reserve its inode before unlinking, and keep the pathname
                // reserved until the replacement inode has been installed.
                let stale = File::open(&tmp)?;
                owner.identify(&stale)?;
                std::fs::remove_file(&tmp)?;
                drop(stale);
                owner.release_inode();
            }
            Ok(_) => return Err(Error::ChangedFile),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        // Apply and persist access permissions before writing private data.
        file.set_permissions(permissions.clone())?;
        #[cfg(test)]
        let synchronized =
            checkpoint_test_error("checkpoint-permissions-sync").and_then(|()| file.sync_all());
        #[cfg(not(test))]
        let synchronized = file.sync_all();
        synchronized?;
        owner.identify(&file)?;
        let (mut replacement, _) = Engine::recover(file, 0, self.inner.limits)?;
        replacement.append(1, payload)?;
        // Writing can clear set-ID bits; restore the source mode before sync.
        replacement.storage.set_permissions(permissions)?;
        // Certify the complete replacement before publishing its name.
        #[cfg(test)]
        let synchronized =
            checkpoint_test_error("snapshot-sync").and_then(|()| replacement.storage.sync_all());
        #[cfg(not(test))]
        let synchronized = replacement.storage.sync_all();
        synchronized?;
        #[cfg(test)]
        checkpoint_test_point("prepared");
        #[cfg(test)]
        checkpoint_test_error("prepared")?;
        let published = std::fs::rename(&tmp, &self.path);
        #[cfg(test)]
        let published = published.and_then(|()| checkpoint_test_error("rename"));
        if let Err(error) = published {
            self.inner.poisoned = true;
            return Err(error.into());
        }
        #[cfg(test)]
        checkpoint_test_point("renamed");
        let retired = match self._ownership.adopt_replacement(&mut owner) {
            Ok(retired) => retired,
            Err(error) => {
                self.inner.poisoned = true;
                return Err(error);
            }
        };
        self.inner = replacement;
        drop(retired);
        let parent = self.path.parent().ok_or(Error::ChangedFile)?;
        #[cfg(test)]
        let synchronized = checkpoint_test_error("renamed")
            .and_then(|()| File::open(parent).and_then(|directory| directory.sync_all()));
        #[cfg(not(test))]
        let synchronized = File::open(parent).and_then(|directory| directory.sync_all());
        if let Err(error) = synchronized {
            self.inner.poisoned = true;
            return Err(error.into());
        }
        #[cfg(test)]
        checkpoint_test_point("synced");
        Ok(())
    }

    /// Append using a caller-supplied payload checksum.
    ///
    /// [`checksum_reusing_record_crc`] builds that value from a validated
    /// single-batch record CRC plus the bytes before the attribute field,
    /// skipping a second scan of the records.
    pub(crate) fn append_with_checksum(
        &mut self,
        record_count: u32,
        payload: &[u8],
        checksum: u32,
    ) -> Result<Append, Error> {
        self.inner
            .append_checksummed(record_count, payload, checksum)
    }

    /// Write one entry and return a handle for a later `sync_data`.
    ///
    /// The offset index advances only in [`Self::commit_staged`], after that
    /// sync succeeds. [`Self::abort_staged`] poisons the handle instead.
    /// A crash after the write and before commit recovers the entry on reopen,
    /// the same window as a crash during [`Self::append`]'s sync.
    /// A second call while an entry is already staged poisons the handle.
    /// [`Self::append_staged_grouped`] is the only way to queue another entry
    /// behind the first and cover both with one sync.
    pub(crate) fn append_staged(
        &mut self,
        record_count: u32,
        payload: &[u8],
        checksum: u32,
    ) -> Result<SyncFile, Error> {
        self.append_staged_inner(record_count, payload, checksum, false)
    }

    /// Queue another entry behind one already staged on this handle.
    ///
    /// Writes stay in order. One `sync_data` on the last handle
    /// covers every earlier write. [`Self::commit_staged`] must then run once
    /// per entry, oldest first. A crash before that sync recovers whatever
    /// complete entries reached disk, the same window as one staged append.
    pub(crate) fn append_staged_grouped(
        &mut self,
        record_count: u32,
        payload: &[u8],
        checksum: u32,
    ) -> Result<SyncFile, Error> {
        self.append_staged_inner(record_count, payload, checksum, true)
    }

    fn append_staged_inner(
        &mut self,
        record_count: u32,
        payload: &[u8],
        checksum: u32,
        extend: bool,
    ) -> Result<SyncFile, Error> {
        self.inner.stage(record_count, payload, checksum, extend)?;
        let result = self._ownership.sync_file(&self.inner.storage);
        if result.is_err() {
            self.inner.abort_staged();
        }
        result
    }

    /// Synchronize everything written through this handle.
    pub(crate) fn synchronize(&self) -> Result<(), Error> {
        Ok(self.inner.storage.sync_data()?)
    }

    /// Publish the staged entry after its handle has been synchronized.
    pub(crate) fn commit_staged(&mut self) -> Result<Append, Error> {
        self.inner.commit_staged()
    }

    /// Drop the newest staged entry and truncate the file back to its start.
    ///
    /// Returns that entry's first offset. Used when a later grouped produce
    /// is rejected before sync. Earlier staged entries stay queued. A
    /// truncate failure poisons the handle.
    pub(crate) fn unstage_last(&mut self) -> Result<u64, Error> {
        self.inner.unstage_last()
    }

    /// Drop a staged entry from memory and require reopen.
    pub(crate) fn abort_staged(&mut self) {
        self.inner.abort_staged();
    }

    /// Fetch bounded whole entries containing/following `first_offset`.
    ///
    /// An offset within an entry returns that whole entry. Offsets at/beyond the
    /// next offset return an empty vector; offsets before the base fail. Output
    /// charges `size_of::<Entry>() + payload.len()` per entry. If the first entry
    /// cannot fit, return an error; if a later entry cannot fit, stop successfully.
    /// I/O/integrity failures poison the handle and return no partial vector.
    pub fn fetch(
        &mut self,
        first_offset: u64,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Vec<Entry>, Error> {
        self.inner.fetch(first_offset, max_entries, max_bytes)
    }

    /// Locate the committed entries from exactly `offset` up to `end_offset`
    /// that fit `available` bytes, without reading them.
    ///
    /// The plan can be read on another thread: committed bytes never change.
    /// `None` means the caller must use the ordinary read, which also reports
    /// every error.
    #[cfg(unix)]
    pub(crate) fn plan_read(
        &mut self,
        offset: u64,
        end_offset: u64,
        available: usize,
        max_entries: usize,
    ) -> Option<PlannedRead> {
        let inner = &mut self.inner;
        if inner.poisoned || !inner.staged.is_empty() || inner.ensure_length().is_err() {
            return None;
        }
        let start = inner
            .index
            .partition_point(|entry| entry.next_offset <= offset);
        let mut entries = Vec::new();
        let (mut next_offset, mut bytes) = (offset, 0usize);
        for entry in inner.index[start..].iter().take(max_entries) {
            let total = bytes.saturating_add(entry.payload_len as usize);
            if entry.first_offset != next_offset
                || entry.next_offset > end_offset
                || total > available
            {
                break;
            }
            entries.try_reserve(1).ok()?;
            entries.push(PlannedEntry {
                position: entry.position + ENTRY_HEADER as u64,
                len: entry.payload_len as usize,
                checksum: entry.checksum,
            });
            bytes = total;
            next_offset = entry.next_offset;
        }
        if bytes < PlannedRead::MIN_BYTES {
            return None;
        }
        Some(PlannedRead {
            file: self._ownership.sync_file(&self.inner.storage).ok()?,
            entries,
            bytes,
        })
    }

    /// The next read stats the file again. Fetch checks the length once per request.
    pub(crate) fn invalidate_length_observation(&mut self) {
        self.inner.length_ok = false;
    }

    /// Append the whole containing entry, observing the single-entry fetch
    /// budget and restoring the destination on failure.
    pub(crate) fn fetch_one_into(
        &mut self,
        first_offset: u64,
        max_bytes: usize,
        dest: &mut Vec<u8>,
        ahead: Option<ReadAhead<'_>>,
    ) -> Result<Option<PayloadView>, Error> {
        self.inner
            .fetch_one_into(first_offset, max_bytes, dest, ahead)
    }

    /// Append the next complete entry already in this Fetch window. A miss
    /// leaves the cursor and output alone, so normal Fetch can handle an
    /// interior offset, a partial page, or the next disk window.
    pub(crate) fn fetch_cached_into(
        &mut self,
        window: &mut FetchWindow,
        offset: u64,
        end_offset: u64,
        available: usize,
        dest: &mut Vec<u8>,
    ) -> Result<Option<PayloadView>, Error> {
        let Some(index) = self.inner.index.get(window.next_index) else {
            return Ok(None);
        };
        let len = index.payload_len as usize;
        if index.first_offset != offset || index.next_offset > end_offset || len > available {
            return Ok(None);
        }
        let Some(bytes) = window.entry(index) else {
            return Ok(None);
        };
        if let Err(error) = append_window_entry(bytes, index, self.inner.limits, dest) {
            self.inner.read_pos = None;
            self.inner.length_ok = false;
            self.inner.poisoned = true;
            return Err(error);
        }
        window.next_index += 1;
        Ok(Some(PayloadView {
            first_offset: offset,
            record_count: index.record_count,
            len,
        }))
    }

    /// Configured first logical offset.
    pub fn base_offset(&self) -> u64 {
        self.inner.base_offset
    }
    /// Next committed logical offset; failed appends never advance this value.
    pub fn next_offset(&self) -> u64 {
        self.inner.next_offset
    }
    /// Complete synchronized file length retained by this handle.
    pub fn file_bytes(&self) -> u64 {
        self.inner.file_bytes
    }
    /// Number of retained committed offset-index entries.
    pub fn entry_count(&self) -> usize {
        self.inner.index.len()
    }
    pub(crate) fn index_capacity_bytes(&self) -> usize {
        self.inner.index.capacity() * size_of::<Index>()
    }
    /// Whether a failure requires reopening before further append/fetch calls.
    pub fn is_poisoned(&self) -> bool {
        self.inner.poisoned
    }
}

// Private I/O core supports deterministic partial-read/write/sync failures in
// tests. Production durability is always File::sync_data, not an injected API.
trait Storage: Read + Write + Seek {
    fn byte_len(&mut self) -> io::Result<u64>;
    fn truncate_to(&mut self, length: u64) -> io::Result<()>;
    fn synchronize(&mut self) -> io::Result<()>;
}
impl Storage for File {
    fn byte_len(&mut self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }
    fn truncate_to(&mut self, length: u64) -> io::Result<()> {
        self.set_len(length)
    }
    fn synchronize(&mut self) -> io::Result<()> {
        self.sync_data()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Index {
    first_offset: u64,
    next_offset: u64,
    position: u64,
    payload_len: u32,
    record_count: u32,
    checksum: u32,
    // Set by write_planned before publication, or read from a verified header.
    header_checksum: u32,
}
struct Staged {
    index: Index,
    file_bytes: u64,
}
struct Engine<S> {
    storage: S,
    limits: Limits,
    base_offset: u64,
    header_epoch: Option<i32>,
    next_offset: u64,
    file_bytes: u64,
    index: Vec<Index>,
    poisoned: bool,
    staged: VecDeque<Staged>,
    /// File position after the last successful read or append. The next
    /// contiguous read skips `seek`.
    read_pos: Option<u64>,
    /// `byte_len` matched `file_bytes` since the last mutation or explicit
    /// invalidation. Later reads in that interval skip the stat.
    length_ok: bool,
}

/// Running file fingerprint after `header` and a payload whose CRC is known.
///
/// `payload_crc` is `crc32c` of that payload and `payload_len` is its length.
/// The result matches hashing the payload a second time.
pub(crate) fn extend_fingerprint(
    fingerprint: u32,
    header: &[u8],
    payload_crc: u32,
    payload_len: usize,
) -> u32 {
    let with_header = crc32c::crc32c_append(fingerprint, header);
    crate::crc::combine(with_header, payload_crc, payload_len)
}

/// Journal checksum of `payload`.
///
/// A single Kafka record batch stores its CRC32-C at [`batch::CRC`] over the
/// bytes from [`batch::ATTRIBUTES`] to the end. That suffix is outside the
/// base-offset and leader-epoch fields, so a validated batch can reuse it.
/// Several batches reuse each stored CRC when their lengths tile the payload.
pub(crate) fn checksum_reusing_record_crc(payload: &[u8], batches: usize) -> u32 {
    if batches == 1 && payload.len() >= batch::ATTRIBUTES {
        let mut crc_bytes = [0u8; 4];
        crc_bytes.copy_from_slice(&payload[batch::CRC..batch::ATTRIBUTES]);
        let suffix = u32::from_be_bytes(crc_bytes);
        return crate::crc::combine(
            crc32c::crc32c(&payload[..batch::ATTRIBUTES]),
            suffix,
            payload.len() - batch::ATTRIBUTES,
        );
    }
    if batches > 1 {
        if let Some(sum) = checksum_from_batch_crcs(payload, batches) {
            return sum;
        }
    }
    crate::crc::hash(payload)
}

/// Journal checksum from each batch CRC when `payload` is exactly `batches` batches.
///
/// Each batch length must cover that batch, and the stored CRC must sit at
/// [`batch::CRC`]. A shape that does not match returns `None` so the caller
/// hashes the bytes directly.
fn checksum_from_batch_crcs(payload: &[u8], batches: usize) -> Option<u32> {
    let mut fingerprint = 0u32;
    let mut offset = 0usize;
    for _ in 0..batches {
        let header = payload.get(offset..offset.checked_add(batch::ATTRIBUTES)?)?;
        let length_bytes: [u8; 4] = header.get(batch::LENGTH..batch::PREFIX)?.try_into().ok()?;
        let batch_len = usize::try_from(i32::from_be_bytes(length_bytes))
            .ok()?
            .checked_add(batch::PREFIX)?;
        if batch_len < batch::ATTRIBUTES {
            return None;
        }
        let end = offset.checked_add(batch_len)?;
        if end > payload.len() {
            return None;
        }
        let crc_bytes: [u8; 4] = header.get(batch::CRC..batch::ATTRIBUTES)?.try_into().ok()?;
        let suffix_len = batch_len.checked_sub(batch::ATTRIBUTES)?;
        fingerprint = extend_fingerprint(
            fingerprint,
            header,
            u32::from_be_bytes(crc_bytes),
            suffix_len,
        );
        offset = end;
    }
    if offset == payload.len() {
        Some(fingerprint)
    } else {
        None
    }
}

fn corrupt(position: u64, kind: Corruption) -> Error {
    Error::Corrupt {
        byte_offset: position,
        kind,
    }
}
fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}
fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
        bytes[offset + 4],
        bytes[offset + 5],
        bytes[offset + 6],
        bytes[offset + 7],
    ])
}
fn read_complete(reader: &mut impl Read, output: &mut [u8]) -> io::Result<usize> {
    let mut done = 0;
    while done < output.len() {
        match reader.read(&mut output[done..]) {
            Ok(0) => break,
            Ok(count) => done += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(done)
}
fn require_read(reader: &mut impl Read, output: &mut [u8]) -> io::Result<()> {
    if read_complete(reader, output)? != output.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "journal changed during read",
        ));
    }
    Ok(())
}

/// Read exactly `len` bytes without zero-filling them first.
///
/// `Read::read_to_end` fills reserved capacity directly. A short read is the
/// same interrupted-tail failure as [`require_read`].
fn read_exact_into(reader: &mut impl Read, dest: &mut Vec<u8>, len: usize) -> Result<(), Error> {
    let start = dest.len();
    // Geometric growth: a fetch appends many entries into one buffer.
    dest.try_reserve(len).map_err(|_| Error::AllocationFailed)?;
    let limit = u64::try_from(len).map_err(|_| Error::AllocationFailed)?;
    let result = reader.take(limit).read_to_end(dest);
    let complete = matches!(result, Ok(n) if n == len) && dest.len() == start.saturating_add(len);
    if complete {
        return Ok(());
    }
    dest.truncate(start);
    match result {
        Ok(_) => {
            Err(io::Error::new(io::ErrorKind::UnexpectedEof, "journal changed during read").into())
        }
        Err(error) => Err(error.into()),
    }
}

fn file_header(base_offset: u64) -> [u8; FILE_HEADER] {
    let mut header = [0; FILE_HEADER];
    header[..8].copy_from_slice(FILE_MAGIC);
    header[8..16].copy_from_slice(&base_offset.to_be_bytes());
    let checksum = crc32c::crc32c(&header[..20]);
    header[20..24].copy_from_slice(&checksum.to_be_bytes());
    header
}
fn replica_file_header(base_offset: u64, epoch: i32) -> Result<[u8; FILE_HEADER], Error> {
    let mut header = file_header(base_offset);
    let encoded = u32::try_from(epoch).map_err(|_| Error::InvalidEntry)? + 1;
    header[16..20].copy_from_slice(&encoded.to_be_bytes());
    let checksum = crc32c::crc32c(&header[..20]);
    header[20..24].copy_from_slice(&checksum.to_be_bytes());
    Ok(header)
}

/// Write `first` then `second` with one vectored transfer.
pub(crate) fn write_two<W: Write>(w: &mut W, first: &[u8], second: &[u8]) -> io::Result<()> {
    let mut slices = [IoSlice::new(first), IoSlice::new(second)];
    let mut bufs: &mut [IoSlice<'_>] = &mut slices;
    while !bufs.is_empty() {
        match w.write_vectored(bufs) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "journal write returned 0",
                ));
            }
            Ok(n) => IoSlice::advance_slices(&mut bufs, n),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn entry_header(index: Index) -> [u8; ENTRY_HEADER] {
    let mut header = [0; ENTRY_HEADER];
    header[..8].copy_from_slice(ENTRY_MAGIC);
    header[8..12].copy_from_slice(&index.payload_len.to_be_bytes());
    header[12..20].copy_from_slice(&index.first_offset.to_be_bytes());
    header[20..24].copy_from_slice(&index.record_count.to_be_bytes());
    header[24..28].copy_from_slice(&index.checksum.to_be_bytes());
    let checksum = crc32c::crc32c(&header[..28]);
    header[28..32].copy_from_slice(&checksum.to_be_bytes());
    header
}
fn validate_prefix(
    header: &[u8],
    expected: u64,
    position: u64,
    limits: Limits,
) -> Result<(), Error> {
    let magic_bytes = header.len().min(8);
    if header[..magic_bytes] != ENTRY_MAGIC[..magic_bytes] {
        return Err(corrupt(position, Corruption::EntryHeader));
    }
    if header.len() >= 12 {
        let length = u32_at(header, 8) as usize;
        if length == 0 {
            return Err(corrupt(position, Corruption::Length));
        }
        if length > limits.max_entry_bytes {
            return Err(Error::EntryTooLarge);
        }
    }
    let offset_bytes = header.len().saturating_sub(12).min(8);
    if offset_bytes > 0 && header[12..12 + offset_bytes] != expected.to_be_bytes()[..offset_bytes] {
        return Err(corrupt(position, Corruption::Offset));
    }
    if header.len() >= 24 {
        let count = u32_at(header, 20);
        if count == 0 {
            return Err(corrupt(position, Corruption::RecordCount));
        }
        if expected.checked_add(u64::from(count)).is_none() {
            return Err(corrupt(position, Corruption::Offset));
        }
    }
    Ok(())
}
fn parse_header(
    header: &[u8; ENTRY_HEADER],
    expected: u64,
    position: u64,
    limits: Limits,
) -> Result<Index, Error> {
    if crc32c::crc32c(&header[..28]) != u32_at(header, 28) {
        return Err(corrupt(position, Corruption::EntryHeader));
    }
    validate_prefix(header, expected, position, limits)?;
    let count = u32_at(header, 20);
    let next_offset = expected
        .checked_add(u64::from(count))
        .ok_or_else(|| corrupt(position, Corruption::Offset))?;
    Ok(Index {
        first_offset: expected,
        next_offset,
        position,
        payload_len: u32_at(header, 8),
        record_count: count,
        checksum: u32_at(header, 24),
        header_checksum: u32_at(header, 28),
    })
}
fn has_later_header(bytes: &[u8], expected_next: u64, limits: Limits) -> bool {
    // Refuse repair conservatively if a later valid header appears within a
    // short tail. Opaque payloads could contain such a header; refusal is safer
    // than deleting a complete later entry after interior byte loss.
    for offset in 0..bytes.len().saturating_sub(ENTRY_HEADER - 1) {
        let candidate = &bytes[offset..offset + ENTRY_HEADER];
        if &candidate[..8] != ENTRY_MAGIC {
            continue;
        }
        let first = u64_at(candidate, 12);
        if first < expected_next {
            continue;
        }
        let mut header = [0; ENTRY_HEADER];
        header.copy_from_slice(candidate);
        if parse_header(&header, first, 0, limits).is_ok() {
            return true;
        }
    }
    false
}

fn reserve_index(index: &mut Vec<Index>, limit: usize, additional: usize) -> Result<(), Error> {
    let required = index
        .len()
        .checked_add(additional)
        .filter(|count| *count <= limit)
        .ok_or(Error::IndexBudgetExceeded)?;
    if required > index.capacity() {
        #[cfg(test)]
        if INDEX_RESERVE_TEST_ERROR.with(|failure| failure.replace(false)) {
            return Err(Error::AllocationFailed);
        }
        let capacity = index.capacity().saturating_mul(2).max(required).min(limit);
        index
            .try_reserve_exact(capacity - index.len())
            .map_err(|_| Error::AllocationFailed)?;
    }
    Ok(())
}

mod ownership {
    #![allow(
        clippy::disallowed_types,
        reason = "Short process-local ownership bookkeeping in a synchronous storage API; no lock spans I/O or an await."
    )]
    use super::Error;
    use std::collections::HashSet;
    use std::fs::{self, File};
    use std::io;
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex, OnceLock};

    #[derive(Clone, PartialEq, Eq, Hash)]
    enum Key {
        Path(PathBuf),
        #[cfg(unix)]
        Inode(u64, u64),
    }
    static OPEN: OnceLock<Mutex<HashSet<Key>>> = OnceLock::new();
    fn registry() -> &'static Mutex<HashSet<Key>> {
        OPEN.get_or_init(|| Mutex::new(HashSet::new()))
    }

    // A private inode descriptor pins the identity until the last owner closes.
    // Remove the key before closing the pin; no usable descriptor is left then.
    struct Lease {
        key: Key,
        #[cfg_attr(not(unix), allow(dead_code))]
        pin: Option<File>,
    }
    impl Drop for Lease {
        fn drop(&mut self) {
            if let Ok(mut open) = registry().lock() {
                open.remove(&self.key);
                if open.is_empty() {
                    open.shrink_to_fit();
                }
            }
        }
    }

    fn register(key: Key, pin: Option<File>) -> Result<Arc<Lease>, Error> {
        {
            let mut open = registry().lock().map_err(|_| Error::OwnershipUnavailable)?;
            if open.contains(&key) {
                return Err(Error::AlreadyOpen);
            }
            open.try_reserve(1).map_err(|_| Error::AllocationFailed)?;
            open.insert(key.clone());
        }
        Ok(Arc::new(Lease { key, pin }))
    }

    pub(super) struct Guard {
        path: Arc<Lease>,
        #[cfg(unix)]
        inode: Option<Arc<Lease>>,
    }

    // The old inode remains reserved until the replaced engine has closed.
    pub(super) struct RetiredInode {
        #[cfg(unix)]
        _inode: Option<Arc<Lease>>,
    }

    /// A staged sync retains both the path and the original inode reservation.
    ///
    /// On Unix that reservation already holds a duplicate of the journal's
    /// descriptor, so a staged sync opens nothing.
    pub(crate) struct SyncFile {
        file: Option<File>,
        _path: Option<Arc<Lease>>,
        #[cfg(unix)]
        inode: Option<Arc<Lease>>,
    }
    impl SyncFile {
        fn file(&self) -> io::Result<&File> {
            #[cfg(unix)]
            let pinned = self.inode.as_ref().and_then(|lease| lease.pin.as_ref());
            #[cfg(not(unix))]
            let pinned = None;
            self.file
                .as_ref()
                .or(pinned)
                .ok_or_else(|| io::Error::other("no journal file"))
        }
        pub(crate) fn sync_data(&self) -> io::Result<()> {
            self.file()?.sync_data()
        }
        /// Read without moving the file cursor the journal uses.
        #[cfg(unix)]
        pub(crate) fn read_exact_at(&self, dest: &mut [u8], position: u64) -> io::Result<()> {
            std::os::unix::fs::FileExt::read_exact_at(self.file()?, dest, position)
        }
        #[cfg(not(unix))]
        pub(crate) fn read_exact_at(&self, _: &mut [u8], _: u64) -> io::Result<()> {
            Err(io::ErrorKind::Unsupported.into())
        }

        #[cfg(test)]
        pub(crate) fn untracked(file: File) -> Self {
            Self {
                file: Some(file),
                _path: None,
                #[cfg(unix)]
                inode: None,
            }
        }
    }

    impl Guard {
        pub(super) fn acquire(path: &Path) -> Result<Self, Error> {
            let key = match fs::canonicalize(path) {
                Ok(path) => path,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    let parent = path
                        .parent()
                        .filter(|p| !p.as_os_str().is_empty())
                        .unwrap_or_else(|| Path::new("."));
                    let name = path.file_name().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "journal path has no file name")
                    })?;
                    fs::canonicalize(parent)?.join(name)
                }
                Err(error) => return Err(Error::Io(error)),
            };
            Ok(Self {
                path: register(Key::Path(key), None)?,
                #[cfg(unix)]
                inode: None,
            })
        }

        pub(super) fn identify(&mut self, file: &File) -> Result<(), Error> {
            #[cfg(unix)]
            {
                if self.inode.is_some() {
                    return Err(Error::OwnershipUnavailable);
                }
                let pin = file.try_clone()?;
                let metadata = pin.metadata()?;
                self.inode = Some(register(
                    Key::Inode(metadata.dev(), metadata.ino()),
                    Some(pin),
                )?);
            }
            #[cfg(not(unix))]
            {
                let _ = file;
            }
            Ok(())
        }

        #[cfg(all(test, unix))]
        pub(super) fn pinned_identity(&self) -> Result<(u64, u64, u64), Error> {
            let metadata = self
                .inode
                .as_ref()
                .and_then(|lease| lease.pin.as_ref())
                .ok_or(Error::OwnershipUnavailable)?
                .metadata()?;
            Ok((metadata.dev(), metadata.ino(), metadata.nlink()))
        }

        pub(super) fn release_inode(&mut self) {
            #[cfg(unix)]
            {
                drop(self.inode.take());
            }
        }

        // Keep the original pathname reservation and install a distinct lease
        // for the replacement. Existing sync files still hold the old lease.
        pub(super) fn adopt_replacement(
            &mut self,
            replacement: &mut Self,
        ) -> Result<RetiredInode, Error> {
            #[cfg(unix)]
            {
                if self.inode.is_none() {
                    return Err(Error::OwnershipUnavailable);
                }
                let new_inode = replacement
                    .inode
                    .take()
                    .ok_or(Error::OwnershipUnavailable)?;
                Ok(RetiredInode {
                    _inode: self.inode.replace(new_inode),
                })
            }
            #[cfg(not(unix))]
            {
                let _ = replacement;
                Ok(RetiredInode {})
            }
        }

        pub(super) fn sync_file(&self, file: &File) -> Result<SyncFile, Error> {
            #[cfg(unix)]
            let (inode, file) = {
                let _ = file;
                let inode = self.inode.as_ref().ok_or(Error::OwnershipUnavailable)?;
                (Arc::clone(inode), None)
            };
            #[cfg(not(unix))]
            let file = Some(file.try_clone()?);
            Ok(SyncFile {
                file,
                _path: Some(Arc::clone(&self.path)),
                #[cfg(unix)]
                inode: Some(inode),
            })
        }
    }
}

impl<S: Storage> Engine<S> {
    fn recover(storage: S, base_offset: u64, limits: Limits) -> Result<(Self, Recovery), Error> {
        Self::recover_with_header(storage, base_offset, limits, false)
    }

    fn recover_with_header(
        mut storage: S,
        base_offset: u64,
        limits: Limits,
        replica_header: bool,
    ) -> Result<(Self, Recovery), Error> {
        let original = storage.byte_len()?;
        if original > limits.max_file_bytes {
            return Err(Error::FileBudgetExceeded);
        }
        storage.seek(SeekFrom::Start(0))?;
        let initialized = original == 0;
        let mut header_epoch = None;
        if initialized {
            storage.write_all(&file_header(base_offset))?;
        } else {
            if original < FILE_HEADER as u64 {
                return Err(corrupt(0, Corruption::FileHeader));
            }
            let mut header = [0; FILE_HEADER];
            require_read(&mut storage, &mut header)?;
            if &header[..8] != FILE_MAGIC
                || (!replica_header && header[16..20] != [0; 4])
                || crc32c::crc32c(&header[..20]) != u32_at(&header, 20)
            {
                return Err(corrupt(0, Corruption::FileHeader));
            }
            let encoded_epoch = u32_at(&header, 16);
            if replica_header && encoded_epoch != 0 {
                header_epoch = Some(
                    i32::try_from(encoded_epoch - 1)
                        .map_err(|_| corrupt(0, Corruption::FileHeader))?,
                );
            }
            if u64_at(&header, 8) != base_offset {
                return Err(Error::BaseOffsetMismatch);
            }
        }
        let observed = if initialized {
            FILE_HEADER as u64
        } else {
            original
        };
        let mut engine = Self {
            storage,
            limits,
            base_offset,
            header_epoch,
            next_offset: base_offset,
            file_bytes: FILE_HEADER as u64,
            index: Vec::new(),
            poisoned: false,
            staged: VecDeque::new(),
            read_pos: None,
            length_ok: false,
        };
        let mut truncated = 0;
        // Recovery consumes consecutive complete entries. Buffer the file reads
        // once across their small headers and payloads.
        let mut reader = BufReader::new(&mut engine.storage);
        let mut scratch = [0; 4096];
        while engine.file_bytes < observed {
            let position = engine.file_bytes;
            let available = observed - position;
            let mut header = [0; ENTRY_HEADER];
            let header_bytes = available.min(ENTRY_HEADER as u64) as usize;
            require_read(&mut reader, &mut header[..header_bytes])?;
            if header_bytes < ENTRY_HEADER {
                validate_prefix(
                    &header[..header_bytes],
                    engine.next_offset,
                    position,
                    limits,
                )?;
                truncated = available;
                break;
            }
            let index = parse_header(&header, engine.next_offset, position, limits)?;
            let total = ENTRY_HEADER as u64 + u64::from(index.payload_len);
            if available < total {
                let tail_len = (available - ENTRY_HEADER as u64) as usize;
                let mut tail = Vec::new();
                read_exact_into(&mut reader, &mut tail, tail_len)?;
                if has_later_header(&tail, index.next_offset, limits) {
                    return Err(corrupt(position, Corruption::InteriorTail));
                }
                truncated = available;
                break;
            }
            if engine.index.len() >= limits.max_index_entries {
                return Err(Error::IndexBudgetExceeded);
            }
            let mut remaining = index.payload_len as usize;
            let mut checksum = 0;
            while remaining > 0 {
                let length = remaining.min(scratch.len());
                require_read(&mut reader, &mut scratch[..length])?;
                checksum = crate::crc::extend(checksum, &scratch[..length]);
                remaining -= length;
            }
            if checksum != index.checksum {
                return Err(corrupt(position, Corruption::PayloadChecksum));
            }
            reserve_index(&mut engine.index, limits.max_index_entries, 1)?;
            engine.index.push(index);
            engine.next_offset = index.next_offset;
            engine.file_bytes = position
                .checked_add(total)
                .ok_or(Error::FileBudgetExceeded)?;
        }
        if engine.storage.byte_len()? != observed {
            return Err(Error::ChangedFile);
        }
        if truncated > 0 {
            engine.storage.truncate_to(engine.file_bytes)?;
        }
        // Complete entries after a failed/uncertain append may still be only in
        // the page cache. Certify all accepted bytes before returning recovery.
        engine.storage.synchronize()?;
        let recovery = Recovery {
            original_file_bytes: original,
            recovered_file_bytes: engine.file_bytes,
            recovered_entries: engine.index.len(),
            truncated_bytes: truncated,
            next_offset: engine.next_offset,
            initialized,
        };
        Ok((engine, recovery))
    }

    fn check_alive(&self) -> Result<(), Error> {
        if self.poisoned {
            Err(Error::Poisoned)
        } else {
            Ok(())
        }
    }
    fn plan(
        &mut self,
        record_count: u32,
        payload: &[u8],
        checksum: u32,
        extend: bool,
    ) -> Result<(Index, u64), Error> {
        self.check_alive()?;
        if !self.staged.is_empty() && !extend {
            self.poisoned = true;
            return Err(Error::Poisoned);
        }
        if record_count == 0 || payload.is_empty() {
            return Err(Error::InvalidEntry);
        }
        if payload.len() > self.limits.max_entry_bytes {
            return Err(Error::EntryTooLarge);
        }
        if self.index.len().saturating_add(self.staged.len()) >= self.limits.max_index_entries {
            return Err(Error::IndexBudgetExceeded);
        }
        let (origin_offset, origin_bytes) = match self.staged.back() {
            Some(staged) => (staged.index.next_offset, staged.file_bytes),
            None => (self.next_offset, self.file_bytes),
        };
        let next_offset = origin_offset
            .checked_add(u64::from(record_count))
            .ok_or(Error::OffsetOverflow)?;
        let total = ENTRY_HEADER as u64 + payload.len() as u64;
        let file_bytes = origin_bytes
            .checked_add(total)
            .ok_or(Error::FileBudgetExceeded)?;
        if file_bytes > self.limits.max_file_bytes {
            return Err(Error::FileBudgetExceeded);
        }
        // Every staged record needs an index slot before it is written. The
        // queued records are published later without another fallible allocation.
        let pending = self
            .staged
            .len()
            .checked_add(1)
            .ok_or(Error::IndexBudgetExceeded)?;
        reserve_index(&mut self.index, self.limits.max_index_entries, pending)?;
        let index = Index {
            first_offset: origin_offset,
            next_offset,
            position: origin_bytes,
            payload_len: payload.len() as u32,
            record_count,
            checksum,
            header_checksum: 0,
        };
        Ok((index, file_bytes))
    }
    fn ensure_length(&mut self) -> Result<(), Error> {
        if self.length_ok {
            return Ok(());
        }
        if self.storage.byte_len()? != self.file_bytes {
            return Err(Error::ChangedFile);
        }
        self.length_ok = true;
        Ok(())
    }
    fn write_planned(&mut self, index: &mut Index, payload: &[u8]) -> Result<(), Error> {
        // `index.position` is the committed end, or the end of an earlier
        // grouped write that is not published yet. Either way it is the
        // length this handle last left on disk.
        if self.storage.byte_len()? != index.position {
            return Err(Error::ChangedFile);
        }
        self.read_pos = None;
        self.length_ok = false;
        self.storage.seek(SeekFrom::Start(index.position))?;
        let header = entry_header(*index);
        index.header_checksum = u32_at(&header, 28);
        write_two(&mut self.storage, &header, payload)?;
        // `file_bytes` stays at the last commit while grouped writes extend
        // the staged tail. The cursor has to follow this write, or the next
        // read of a later entry skips the seek and reads past EOF.
        self.read_pos = index
            .position
            .checked_add(ENTRY_HEADER as u64)
            .and_then(|n| n.checked_add(payload.len() as u64));
        Ok(())
    }
    fn publish(&mut self, index: Index, file_bytes: u64) -> Append {
        let appended = Append {
            first_offset: index.first_offset,
            record_count: index.record_count,
            next_offset: index.next_offset,
            file_bytes,
        };
        self.index.push(index);
        self.next_offset = index.next_offset;
        self.file_bytes = file_bytes;
        appended
    }
    fn append_checksummed(
        &mut self,
        record_count: u32,
        payload: &[u8],
        checksum: u32,
    ) -> Result<Append, Error> {
        let (mut index, file_bytes) = self.plan(record_count, payload, checksum, false)?;
        let result = (|| {
            self.write_planned(&mut index, payload)?;
            self.storage.synchronize()?;
            Ok(())
        })();
        if let Err(error) = result {
            self.poisoned = true;
            return Err(error);
        }
        Ok(self.publish(index, file_bytes))
    }
    fn append(&mut self, record_count: u32, payload: &[u8]) -> Result<Append, Error> {
        self.append_checksummed(record_count, payload, crate::crc::hash(payload))
    }
    fn stage(
        &mut self,
        record_count: u32,
        payload: &[u8],
        checksum: u32,
        extend: bool,
    ) -> Result<(), Error> {
        let (mut index, file_bytes) = self.plan(record_count, payload, checksum, extend)?;
        #[cfg(test)]
        if self.staged.len() == self.staged.capacity()
            && STAGED_RESERVE_TEST_ERROR.with(|failure| failure.replace(false))
        {
            return Err(Error::AllocationFailed);
        }
        self.staged
            .try_reserve(1)
            .map_err(|_| Error::AllocationFailed)?;
        #[cfg(test)]
        STAGE_RESERVATION_OBSERVATION.with(|observation| {
            observation.set(Some((
                self.index.len(),
                self.index.capacity(),
                self.staged.len(),
                self.staged.capacity(),
            )));
        });
        if let Err(error) = self.write_planned(&mut index, payload) {
            self.poisoned = true;
            return Err(error);
        }
        self.staged.push_back(Staged { index, file_bytes });
        Ok(())
    }
    fn commit_staged(&mut self) -> Result<Append, Error> {
        let Some(staged) = self.staged.pop_front() else {
            self.poisoned = true;
            return Err(Error::Poisoned);
        };
        Ok(self.publish(staged.index, staged.file_bytes))
    }
    fn abort_staged(&mut self) {
        if !self.staged.is_empty() {
            self.staged.clear();
            self.poisoned = true;
        }
    }
    fn unstage_last(&mut self) -> Result<u64, Error> {
        let Some(staged) = self.staged.pop_back() else {
            self.poisoned = true;
            return Err(Error::Poisoned);
        };
        if let Err(error) = self.storage.truncate_to(staged.index.position) {
            self.poisoned = true;
            return Err(error.into());
        }
        self.read_pos = None;
        self.length_ok = false;
        Ok(staged.index.first_offset)
    }

    fn fetch(
        &mut self,
        first_offset: u64,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Vec<Entry>, Error> {
        if !self.staged.is_empty() {
            self.abort_staged();
            return Err(Error::Poisoned);
        }
        self.check_alive()?;
        if max_entries == 0
            || max_entries > self.limits.max_index_entries
            || max_bytes == 0
            || max_bytes > self.limits.max_fetch_bytes
        {
            return Err(Error::InvalidFetchLimits);
        }
        if first_offset < self.base_offset {
            return Err(Error::OffsetBeforeBase);
        }
        let start = self
            .index
            .partition_point(|entry| entry.next_offset <= first_offset);
        let mut count = 0usize;
        let mut bytes = 0usize;
        for index in self.index.iter().skip(start).take(max_entries) {
            let charge = size_of::<Entry>()
                .checked_add(index.payload_len as usize)
                .ok_or(Error::FetchBudgetExceeded)?;
            let next = bytes
                .checked_add(charge)
                .ok_or(Error::FetchBudgetExceeded)?;
            if next > max_bytes {
                if count == 0 {
                    return Err(Error::FetchBudgetExceeded);
                }
                break;
            }
            bytes = next;
            count += 1;
        }
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|_| Error::AllocationFailed)?;
        let result = (|| {
            if self.storage.byte_len()? != self.file_bytes {
                return Err(Error::ChangedFile);
            }
            for position in start..start + count {
                let index = self.index[position];
                let mut payload = Vec::new();
                self.read_indexed(&index, &mut payload)?;
                entries.push(Entry {
                    first_offset: index.first_offset,
                    record_count: index.record_count,
                    payload,
                });
            }
            if self.storage.byte_len()? != self.file_bytes {
                return Err(Error::ChangedFile);
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.poisoned = true;
            return Err(error);
        }
        Ok(entries)
    }

    fn fetch_one_into(
        &mut self,
        first_offset: u64,
        max_bytes: usize,
        dest: &mut Vec<u8>,
        ahead: Option<ReadAhead<'_>>,
    ) -> Result<Option<PayloadView>, Error> {
        if !self.staged.is_empty() {
            self.abort_staged();
            return Err(Error::Poisoned);
        }
        self.check_alive()?;
        if max_bytes == 0 || max_bytes > self.limits.max_fetch_bytes {
            return Err(Error::InvalidFetchLimits);
        }
        if first_offset < self.base_offset {
            return Err(Error::OffsetBeforeBase);
        }
        let start = ahead
            .as_ref()
            .map(|a| a.window.next_index)
            .filter(|&i| {
                self.index
                    .get(i)
                    .is_some_and(|entry| entry.first_offset == first_offset)
            })
            .unwrap_or_else(|| {
                self.index
                    .partition_point(|entry| entry.next_offset <= first_offset)
            });
        let Some(index) = self.index.get(start).copied() else {
            return Ok(None);
        };
        let charge = size_of::<Entry>()
            .checked_add(index.payload_len as usize)
            .ok_or(Error::FetchBudgetExceeded)?;
        if charge > max_bytes {
            return Err(Error::FetchBudgetExceeded);
        }
        let mark = dest.len();
        let result = (|| {
            self.ensure_length()?;
            if let Some(ahead) = ahead {
                ahead.window.next_index = start + 1;
                self.read_windowed(start, &index, dest, ahead)
            } else {
                self.read_indexed(&index, dest)
            }
        })();
        if let Err(error) = result {
            dest.truncate(mark);
            self.read_pos = None;
            self.length_ok = false;
            self.poisoned = true;
            return Err(error);
        }
        Ok(Some(PayloadView {
            first_offset: index.first_offset,
            record_count: index.record_count,
            len: index.payload_len as usize,
        }))
    }

    fn read_windowed(
        &mut self,
        start: usize,
        index: &Index,
        dest: &mut Vec<u8>,
        ahead: ReadAhead<'_>,
    ) -> Result<(), Error> {
        if let Some(entry) = ahead.window.entry(index) {
            return append_window_entry(entry, index, self.limits, dest);
        }
        // Bound both the physical read (including headers) and the payload and
        // entry counts the Fetch is still allowed to visit.
        const WINDOW_BYTES: usize = 32 * 1024;
        let mut len = 0;
        let mut payload_left = ahead.payload_bytes;
        for entry in self.index[start..].iter().take(ahead.entries) {
            let bytes = entry.payload_len as usize;
            if bytes > payload_left || ENTRY_HEADER + bytes > WINDOW_BYTES - len {
                break;
            }
            len += ENTRY_HEADER + bytes;
            payload_left -= bytes;
        }
        if len <= ENTRY_HEADER + index.payload_len as usize {
            return self.read_indexed(index, dest);
        }
        self.seek_index(index.position)?;
        // The index gives the exact size. Read the full window in one call
        // when storage allows it, reusing initialized bytes across refills.
        let bytes = &mut ahead.window.bytes;
        bytes
            .try_reserve_exact(len.saturating_sub(bytes.len()))
            .map_err(|_| Error::AllocationFailed)?;
        bytes.resize(len, 0);
        if let Err(error) = require_read(&mut self.storage, bytes) {
            bytes.clear();
            return Err(error.into());
        }
        ahead.window.position = index.position;
        self.read_pos = Some(index.position + len as u64);
        let entry = ahead
            .window
            .entry(index)
            .ok_or_else(|| corrupt(index.position, Corruption::Length))?;
        append_window_entry(entry, index, self.limits, dest)
    }

    fn seek_index(&mut self, position: u64) -> Result<(), Error> {
        if self.read_pos != Some(position) {
            self.storage.seek(SeekFrom::Start(position))?;
        }
        Ok(())
    }

    fn read_indexed(&mut self, index: &Index, dest: &mut Vec<u8>) -> Result<(), Error> {
        self.seek_index(index.position)?;
        let mark = dest.len();
        if let Err(error) = read_indexed_entry(&mut self.storage, index, self.limits, dest) {
            dest.truncate(mark);
            self.read_pos = None;
            return Err(error);
        }
        self.read_pos = Some(index.position + ENTRY_HEADER as u64 + u64::from(index.payload_len));
        Ok(())
    }
}

// Direct disk reads and memory windows share the header and payload checks.
fn read_indexed_entry(
    source: &mut impl Read,
    index: &Index,
    limits: Limits,
    dest: &mut Vec<u8>,
) -> Result<(), Error> {
    let mut header = [0; ENTRY_HEADER];
    require_read(source, &mut header)?;
    check_indexed_header(&header, index, limits)?;
    let mark = dest.len();
    read_exact_into(source, dest, index.payload_len as usize)?;
    check_indexed_payload(&dest[mark..], index)
}

fn check_indexed_header(
    header: &[u8; ENTRY_HEADER],
    index: &Index,
    limits: Limits,
) -> Result<(), Error> {
    // The complete header, including its CRC, was verified during recovery
    // or generated by this writer. Match every on-disk byte to that index.
    if header[..8] != ENTRY_MAGIC[..]
        || u32_at(header, 8) != index.payload_len
        || u64_at(header, 12) != index.first_offset
        || u32_at(header, 20) != index.record_count
        || u32_at(header, 24) != index.checksum
        || u32_at(header, 28) != index.header_checksum
    {
        parse_header(header, index.first_offset, index.position, limits)?;
        return Err(corrupt(index.position, Corruption::EntryHeader));
    }
    Ok(())
}

fn check_indexed_payload(payload: &[u8], index: &Index) -> Result<(), Error> {
    if crate::crc::hash(payload) != index.checksum {
        return Err(corrupt(index.position, Corruption::PayloadChecksum));
    }
    Ok(())
}

#[inline(always)]
fn append_window_entry(
    bytes: &[u8],
    index: &Index,
    limits: Limits,
    dest: &mut Vec<u8>,
) -> Result<(), Error> {
    let (header, payload) = bytes
        .split_first_chunk::<ENTRY_HEADER>()
        .ok_or_else(|| corrupt(index.position, Corruption::Length))?;
    check_indexed_header(header, index, limits)?;
    check_indexed_payload(payload, index)?;
    dest.try_reserve(payload.len())
        .map_err(|_| Error::AllocationFailed)?;
    dest.extend_from_slice(payload);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch;
    use std::cell::Cell;
    use std::io::Cursor;
    use std::rc::Rc;

    fn ownership_test_dir(label: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("pl-owner-{label}-{}-{nanos}", std::process::id()));
        std::fs::create_dir(&dir)?;
        Ok(dir)
    }

    #[test]
    fn staged_sync_retains_the_path_after_journal_drop() -> Result<(), Box<dyn std::error::Error>> {
        let dir = ownership_test_dir("stage")?;
        let path = dir.join("log");
        let (mut log, _) = Journal::open(&path, 0, Limits::default())?;
        let ticket = log.append_staged(1, b"staged", crc32c::crc32c(b"staged"))?;
        ticket.sync_data()?;
        log.commit_staged()?;
        drop(log);
        assert!(matches!(
            Journal::open(&path, 0, Limits::default()),
            Err(Error::AlreadyOpen)
        ));
        ticket.sync_data()?;
        drop(ticket);
        let (mut reopened, _) = Journal::open(&path, 0, Limits::default())?;
        assert_eq!(reopened.fetch(0, 1, 1024)?[0].payload, b"staged");
        drop(reopened);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[cfg(unix)]
    fn staged_sync_retains_old_generation(epoch: bool) -> Result<(), Box<dyn std::error::Error>> {
        let dir = ownership_test_dir(if epoch { "epoch" } else { "checkpoint" })?;
        let path = dir.join("log");
        let alias = dir.join("old");
        let limits = Limits::default();
        let (mut log, _) = if epoch {
            Journal::open_replica(&path, 0, limits)?
        } else {
            Journal::open(&path, 0, limits)?
        };
        let ticket = log.append_staged(1, b"old", crc32c::crc32c(b"old"))?;
        ticket.sync_data()?;
        log.commit_staged()?;
        std::fs::hard_link(&path, &alias)?;
        if epoch {
            log.persist_replica_epoch(7)?;
        } else {
            log.replace_with_snapshot(b"new")?;
        }

        // Both the new pathname and the old inode stay reserved.
        assert!(matches!(
            Journal::open(&path, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        assert!(matches!(
            Journal::open(&alias, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        drop(log);
        assert!(matches!(
            Journal::open(&path, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        assert!(matches!(
            Journal::open(&alias, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        ticket.sync_data()?;
        drop(ticket);

        let (mut old, _) = if epoch {
            Journal::open_replica(&alias, 0, limits)?
        } else {
            Journal::open(&alias, 0, limits)?
        };
        let (mut current, _) = if epoch {
            Journal::open_replica(&path, 0, limits)?
        } else {
            Journal::open(&path, 0, limits)?
        };
        assert_eq!(old.fetch(0, 1, 1024)?[0].payload, b"old");
        assert_eq!(
            current.fetch(0, 1, 1024)?[0].payload,
            if epoch { b"old" } else { b"new" }
        );
        if epoch {
            assert_eq!(old.replica_epoch(), None);
            assert_eq!(current.replica_epoch(), Some(7));
        }
        drop(current);
        drop(old);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn staged_sync_retains_checkpoint_generation() -> Result<(), Box<dyn std::error::Error>> {
        staged_sync_retains_old_generation(false)
    }

    #[test]
    #[cfg(unix)]
    fn staged_sync_retains_epoch_generation() -> Result<(), Box<dyn std::error::Error>> {
        staged_sync_retains_old_generation(true)
    }

    #[test]
    #[cfg(unix)]
    fn staged_syncs_keep_each_generation_and_path_until_the_last_drop(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = ownership_test_dir("multi-generation")?;
        let path = dir.join("log");
        let old_alias = dir.join("old");
        let new_alias = dir.join("new");
        let limits = Limits::default();
        let (mut log, _) = Journal::open(&path, 0, limits)?;
        let old_ticket = log.append_staged(1, b"old", crc32c::crc32c(b"old"))?;
        old_ticket.sync_data()?;
        log.commit_staged()?;
        std::fs::hard_link(&path, &old_alias)?;
        log.replace_with_snapshot(b"new")?;
        let new_ticket = log.append_staged(1, b"tail", crc32c::crc32c(b"tail"))?;
        new_ticket.sync_data()?;
        log.commit_staged()?;
        std::fs::hard_link(&path, &new_alias)?;
        drop(log);

        assert!(matches!(
            Journal::open(&path, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        assert!(matches!(
            Journal::open(&old_alias, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        assert!(matches!(
            Journal::open(&new_alias, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        drop(old_ticket);
        let (mut old, _) = Journal::open(&old_alias, 0, limits)?;
        assert_eq!(old.fetch(0, 1, 1024)?[0].payload, b"old");
        drop(old);
        assert!(matches!(
            Journal::open(&path, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        assert!(matches!(
            Journal::open(&new_alias, 0, limits),
            Err(Error::AlreadyOpen)
        ));

        drop(new_ticket);
        let (mut current, _) = Journal::open(&path, 0, limits)?;
        assert_eq!(current.fetch(0, 2, 1024)?[0].payload, b"new");
        assert_eq!(current.fetch(0, 2, 1024)?[1].payload, b"tail");
        drop(current);
        let (via_alias, _) = Journal::open(&new_alias, 0, limits)?;
        drop(via_alias);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn old_inode_stays_reserved_until_replaced_engine_closes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = ownership_test_dir("retired-engine")?;
        let path = dir.join("log");
        let alias = dir.join("old");
        let tmp = dir.join("replacement");
        let limits = Limits::default();
        let (mut log, _) = Journal::open(&path, 0, limits)?;
        log.append(1, b"old")?;
        std::fs::hard_link(&path, &alias)?;
        let replacement_file = File::create(&tmp)?;
        let mut replacement = ownership::Guard::acquire(&tmp)?;
        replacement.identify(&replacement_file)?;
        drop(replacement_file);
        let retired = log._ownership.adopt_replacement(&mut replacement)?;
        assert!(matches!(
            Journal::open(&alias, 0, limits),
            Err(Error::AlreadyOpen)
        ));
        let Journal {
            inner, _ownership, ..
        } = log;
        drop(inner);
        drop(retired);
        let (mut old, _) = Journal::open(&alias, 0, limits)?;
        assert_eq!(old.fetch(0, 1, 1024)?[0].payload, b"old");
        drop(old);
        drop(_ownership);
        drop(replacement);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn journal_and_cursor_keep_inode_pinned_through_close() -> Result<(), Box<dyn std::error::Error>>
    {
        use std::os::unix::fs::MetadataExt;

        let dir = ownership_test_dir("file-pin")?;
        for cursor in [false, true] {
            let path = dir.join(if cursor { "cursor" } else { "journal" });
            let alias = dir.join(if cursor {
                "cursor-alias"
            } else {
                "journal-alias"
            });
            let (mut log, _) = Journal::open(&path, 0, Limits::default())?;
            log.append(1, b"data")?;
            drop(log);
            std::fs::hard_link(&path, &alias)?;
            let file = File::open(&path)?;
            let metadata = file.metadata()?;
            let identity = (metadata.dev(), metadata.ino(), 1);
            drop(file);
            if cursor {
                let owner = CheckedCursor::open(&path, 0, Limits::default())?;
                std::fs::remove_file(&path)?;
                let CheckedCursor {
                    file, _ownership, ..
                } = owner;
                drop(file);
                assert_eq!(_ownership.pinned_identity()?, identity);
                assert!(matches!(
                    Journal::open(&alias, 0, Limits::default()),
                    Err(Error::AlreadyOpen)
                ));
                drop(_ownership);
            } else {
                let (owner, _) = Journal::open(&path, 0, Limits::default())?;
                std::fs::remove_file(&path)?;
                let Journal {
                    inner, _ownership, ..
                } = owner;
                drop(inner);
                assert_eq!(_ownership.pinned_identity()?, identity);
                assert!(matches!(
                    Journal::open(&alias, 0, Limits::default()),
                    Err(Error::AlreadyOpen)
                ));
                drop(_ownership);
            }
            let (mut reopened, _) = Journal::open(&alias, 0, Limits::default())?;
            assert_eq!(reopened.fetch(0, 1, 1024)?[0].payload, b"data");
            drop(reopened);

            let unlinked = dir.join(if cursor {
                "cursor-unlinked"
            } else {
                "journal-unlinked"
            });
            let fresh = dir.join(if cursor {
                "cursor-fresh"
            } else {
                "journal-fresh"
            });
            let (log, _) = Journal::open(&unlinked, 0, Limits::default())?;
            let metadata = std::fs::metadata(&unlinked)?;
            let identity = (metadata.dev(), metadata.ino());
            let check_pin = |guard: ownership::Guard| -> Result<(), Box<dyn std::error::Error>> {
                assert_eq!(guard.pinned_identity()?, (identity.0, identity.1, 0));
                let (other, _) = Journal::open(&fresh, 0, Limits::default())?;
                let metadata = std::fs::metadata(&fresh)?;
                assert_ne!((metadata.dev(), metadata.ino()), identity);
                drop(other);
                drop(guard);
                let (new, _) = Journal::open(&unlinked, 0, Limits::default())?;
                drop(new);
                Ok(())
            };
            if cursor {
                drop(log);
                let owner = CheckedCursor::open(&unlinked, 0, Limits::default())?;
                std::fs::remove_file(&unlinked)?;
                let CheckedCursor {
                    file, _ownership, ..
                } = owner;
                drop(file);
                check_pin(_ownership)?;
            } else {
                std::fs::remove_file(&unlinked)?;
                let Journal {
                    inner, _ownership, ..
                } = log;
                drop(inner);
                check_pin(_ownership)?;
            }
        }
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn directory_ownership_pins_a_temporary_handle() -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::MetadataExt;

        let root = ownership_test_dir("dir-pin")?;
        let path = root.join("owned");
        std::fs::create_dir(&path)?;
        let metadata = std::fs::metadata(&path)?;
        let mut owner = DirectoryOwnership::acquire(&path)?;
        owner.identify(&File::open(&path)?)?;
        let mut other = DirectoryOwnership::acquire(&root.join("other"))?;
        assert!(matches!(
            other.identify(&File::open(&path)?),
            Err(Error::AlreadyOpen)
        ));
        drop(other);
        std::fs::remove_dir(&path)?;
        assert_eq!(
            owner.0.pinned_identity()?,
            (metadata.dev(), metadata.ino(), 0)
        );
        drop(owner);
        std::fs::create_dir(&path)?;
        let mut reopened = DirectoryOwnership::acquire(&path)?;
        reopened.identify(&File::open(&path)?)?;
        drop(reopened);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    #[cfg(target_os = "linux")]
    #[ignore = "descriptor measurement must run alone"]
    fn ownership_descriptor_cost() -> Result<(), Box<dyn std::error::Error>> {
        fn descriptors() -> Result<usize, std::io::Error> {
            Ok(std::fs::read_dir("/proc/self/fd")?.count())
        }
        let root = ownership_test_dir("fd-cost")?;
        let baseline = descriptors()?;
        let (mut journal, _) = Journal::open(root.join("log"), 0, Limits::default())?;
        let journal_open = descriptors()?;
        let ticket = journal.append_staged(1, b"data", crc32c::crc32c(b"data"))?;
        let staged = descriptors()?;
        drop(journal);
        let ticket_only = descriptors()?;
        drop(ticket);
        let after = descriptors()?;
        let mut directory = DirectoryOwnership::acquire(&root)?;
        directory.identify(&File::open(&root)?)?;
        let directory_open = descriptors()?;
        drop(directory);
        let directory_closed = descriptors()?;
        println!(
            "PL_FD_COST baseline={baseline} journal={journal_open} staged={staged} ticket_only={ticket_only} after={after} directory={directory_open} directory_closed={directory_closed}"
        );
        assert_eq!(journal_open, baseline + 2);
        assert_eq!(staged, journal_open, "a staged append opens no file");
        assert_eq!(ticket_only, baseline + 1);
        assert_eq!(after, baseline);
        assert_eq!(directory_open, baseline + 1);
        assert_eq!(directory_closed, baseline);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    #[cfg(target_os = "linux")]
    #[ignore = "run alone with a small descriptor limit"]
    fn ownership_descriptor_exhaustion_releases_reservations(
    ) -> Result<(), Box<dyn std::error::Error>> {
        fn exhaust() -> Result<Vec<File>, Box<dyn std::error::Error>> {
            let mut files = Vec::new();
            for _ in 0..256 {
                match File::open("/dev/null") {
                    Ok(file) => files.push(file),
                    Err(error) if error.raw_os_error() == Some(24) => return Ok(files),
                    Err(error) => return Err(error.into()),
                }
            }
            Err("descriptor limit was not reached within 256 handles".into())
        }

        let root = ownership_test_dir("fd-exhaustion")?;
        let path = root.join("log");
        let spare = File::open("/dev/null")?;
        let held = exhaust()?;
        drop(spare);
        assert!(matches!(
            Journal::open(&path, 0, Limits::default()),
            Err(Error::Io(error)) if error.raw_os_error() == Some(24)
        ));
        // The new file exists: opening it succeeded and duplicating the pin failed.
        assert!(path.exists());
        drop(held);
        let (mut log, _) = Journal::open(&path, 0, Limits::default())?;
        let held = exhaust()?;
        // Appends keep working: a staged sync reuses the journal's own pin.
        let ticket = log.append_staged(1, b"staged", crc32c::crc32c(b"staged"))?;
        ticket.sync_data()?;
        let _appended = log.commit_staged()?;
        drop(ticket);
        drop(held);
        drop(log);
        let (mut reopened, _) = Journal::open(&path, 0, Limits::default())?;
        assert_eq!(reopened.fetch(0, 1, 1024)?[0].payload, b"staged");
        drop(reopened);

        let mut directory = DirectoryOwnership::acquire(&root)?;
        let source = File::open(&root)?;
        let held = exhaust()?;
        assert!(matches!(
            directory.identify(&source),
            Err(Error::Io(error)) if error.raw_os_error() == Some(24)
        ));
        drop(source);
        drop(directory);
        drop(held);
        let mut reopened = DirectoryOwnership::acquire(&root)?;
        reopened.identify(&File::open(&root)?)?;
        drop(reopened);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn a_known_payload_crc_extends_the_fingerprint() {
        let header = [1u8, 2, 3, 4, 5, 6, 7, 8];
        let payload = b"records-in-the-log-entry";
        let start = 0xabcd_u32;
        let direct = crc32c::crc32c_append(crc32c::crc32c_append(start, &header), payload);
        let combined = extend_fingerprint(start, &header, crc32c::crc32c(payload), payload.len());
        assert_eq!(combined, direct);
        let empty = extend_fingerprint(start, &header, crc32c::crc32c(&[]), 0);
        assert_eq!(empty, crc32c::crc32c_append(start, &header));
    }

    #[test]
    fn repeated_reads_append_without_dropping_earlier_bytes() {
        let mut src = Cursor::new(vec![7u8; 24]);
        let mut dest = Vec::new();
        read_exact_into(&mut src, &mut dest, 8).unwrap();
        read_exact_into(&mut src, &mut dest, 8).unwrap();
        read_exact_into(&mut src, &mut dest, 8).unwrap();
        assert_eq!(dest, vec![7u8; 24]);
    }

    struct Faults {
        cursor: Cursor<Vec<u8>>,
        read_calls: usize,
        read_chunk: usize,
        interruptions: usize,
        read_budget: Option<usize>,
        write_budget: Option<usize>,
        zero_write: bool,
        fail_sync: bool,
        fail_truncate: bool,
        sync_attempts: Rc<Cell<usize>>,
        truncations: Rc<Cell<usize>>,
        synchronized: Vec<Vec<u8>>,
    }
    impl Faults {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                cursor: Cursor::new(bytes),
                read_calls: 0,
                read_chunk: usize::MAX,
                interruptions: 0,
                read_budget: None,
                write_budget: None,
                zero_write: false,
                fail_sync: false,
                fail_truncate: false,
                sync_attempts: Rc::new(Cell::new(0)),
                truncations: Rc::new(Cell::new(0)),
                synchronized: Vec::new(),
            }
        }
    }
    impl Read for Faults {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            self.read_calls += 1;
            if self.interruptions > 0 {
                self.interruptions -= 1;
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let limit = output
                .len()
                .min(self.read_chunk)
                .min(self.read_budget.unwrap_or(usize::MAX));
            let read = self.cursor.read(&mut output[..limit])?;
            if let Some(budget) = &mut self.read_budget {
                *budget -= read;
            }
            Ok(read)
        }
    }
    impl Write for Faults {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            if self.zero_write {
                return Ok(0);
            }
            if self.write_budget == Some(0) {
                return Err(io::Error::other("injected write failure"));
            }
            let length = input.len().min(self.write_budget.unwrap_or(usize::MAX));
            let written = self.cursor.write(&input[..length])?;
            if let Some(budget) = &mut self.write_budget {
                *budget -= written;
            }
            Ok(written)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl Seek for Faults {
        fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
            self.cursor.seek(position)
        }
    }
    impl Storage for Faults {
        fn byte_len(&mut self) -> io::Result<u64> {
            Ok(self.cursor.get_ref().len() as u64)
        }
        fn truncate_to(&mut self, length: u64) -> io::Result<()> {
            self.truncations.set(self.truncations.get() + 1);
            if self.fail_truncate {
                return Err(io::Error::other("injected truncate failure"));
            }
            self.cursor.get_mut().truncate(length as usize);
            Ok(())
        }
        fn synchronize(&mut self) -> io::Result<()> {
            self.sync_attempts.set(self.sync_attempts.get() + 1);
            if self.fail_sync {
                return Err(io::Error::other("injected sync failure"));
            }
            self.synchronized.push(self.cursor.get_ref().clone());
            Ok(())
        }
    }
    fn engine(base: u64) -> Result<Engine<Faults>, Error> {
        Ok(Engine::recover(Faults::new(Vec::new()), base, Limits::default())?.0)
    }
    fn persisted() -> Result<Vec<u8>, Error> {
        let mut journal = engine(7)?;
        journal.append(3, &vec![b'a'; 8201])?;
        journal.append(2, b"next")?;
        Ok(journal.storage.cursor.into_inner())
    }

    #[test]
    fn sized_window_reads_once_and_retries_partial_refills() -> Result<(), Error> {
        let mut log = engine(0)?;
        for value in 0..6 {
            log.append(1, &vec![value; 10_000])?;
        }
        let mut window = FetchWindow::default();
        let mut dest = Vec::new();
        let calls = log.storage.read_calls;
        log.fetch_one_into(0, 32768, &mut dest, Some(window.bounded(20_000, 2)))?;
        assert_eq!(log.storage.read_calls - calls, 1);
        log.fetch_one_into(1, 32768, &mut dest, Some(window.bounded(10_000, 1)))?;
        assert_eq!(log.storage.read_calls - calls, 1);

        log.storage.read_chunk = 4096;
        log.storage.interruptions = 1;
        log.fetch_one_into(2, 32768, &mut dest, Some(window.bounded(20_000, 2)))?;
        log.fetch_one_into(3, 32768, &mut dest, Some(window.bounded(10_000, 1)))?;
        let calls_per_refill = (2 * (10_000 + ENTRY_HEADER)).div_ceil(4096);
        assert_eq!(log.storage.read_calls - calls, 2 + calls_per_refill);
        assert_eq!(dest.len(), 40_000);
        for (offset, payload) in dest.as_chunks::<10_000>().0.iter().enumerate() {
            assert!(payload.iter().all(|&value| usize::from(value) == offset));
        }

        log.storage.read_budget = Some(10_030);
        assert!(matches!(
            log.fetch_one_into(4, 32768, &mut dest, Some(window.bounded(20_000, 2))),
            Err(Error::Io(_))
        ));
        assert!(window.bytes.is_empty() && log.poisoned);
        assert_eq!(dest.len(), 40_000);
        Ok(())
    }

    #[test]
    fn fetch_window_reads_only_complete_entries_within_both_budgets() -> Result<(), Error> {
        // The first offset is inside a two-record entry. The third entry is
        // present on disk but outside either the byte or entry budget.
        for (bytes, entries) in [(6, 3), (100, 2)] {
            let mut log = engine(0)?;
            log.append(2, b"one")?;
            log.append(1, b"two")?;
            log.append(1, b"end")?;
            let mut window = FetchWindow::default();
            let mut dest = vec![7];
            log.storage.read_budget = Some(2 * (ENTRY_HEADER + 3));
            let first =
                log.fetch_one_into(1, 4096, &mut dest, Some(window.bounded(bytes, entries)))?;
            assert_eq!(first.unwrap().first_offset, 0);
            assert_eq!(log.storage.read_budget, Some(0));
            let second = log.fetch_one_into(2, 4096, &mut dest, Some(window.bounded(3, 1)))?;
            assert_eq!(second.unwrap().first_offset, 2);
            assert_eq!(dest, b"\x07onetwo");
            // A true short read on the following refill preserves earlier bytes.
            assert!(matches!(
                log.fetch_one_into(3, 4096, &mut dest, Some(window.bounded(3, 1))),
                Err(Error::Io(_))
            ));
            assert_eq!(dest, b"\x07onetwo");
            assert!(log.poisoned);
        }
        Ok(())
    }

    #[test]
    fn fetch_window_keeps_oversize_entries_on_the_direct_path() -> Result<(), Error> {
        let mut log = engine(0)?;
        let large = vec![5; 40 * 1024];
        log.append(1, b"before")?;
        log.append(1, &large)?;
        log.append(1, b"after")?;
        let mut window = FetchWindow::default();
        let mut dest = Vec::new();
        for offset in 0..3 {
            log.fetch_one_into(
                offset,
                64 * 1024,
                &mut dest,
                Some(window.bounded(64 * 1024, 3)),
            )?;
            assert!(window.bytes.is_empty());
        }
        assert_eq!(&dest[..6], b"before");
        assert_eq!(&dest[6..6 + large.len()], &large);
        assert_eq!(&dest[6 + large.len()..], b"after");
        Ok(())
    }

    #[test]
    fn indexed_header_matches_all_bytes_written_and_recovered() -> Result<(), Error> {
        let mut written = engine(11)?;
        written.append(2, b"records")?;
        let index = written.index[0];
        let (reopened, _) = Engine::recover(written.storage, 11, Limits::default())?;
        let header = entry_header(index);
        for expected in [index, reopened.index[0]] {
            check_indexed_header(&header, &expected, Limits::default())?;
            for i in 0..header.len() {
                let mut changed = header;
                changed[i] ^= 1;
                assert!(check_indexed_header(&changed, &expected, Limits::default()).is_err());
                if i < 28 {
                    let crc = crc32c::crc32c(&changed[..28]);
                    changed[28..].copy_from_slice(&crc.to_be_bytes());
                    assert!(check_indexed_header(&changed, &expected, Limits::default()).is_err());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn fetch_window_validates_each_header_and_payload_before_delivery() -> Result<(), Error> {
        for damaged_byte in [0, ENTRY_HEADER] {
            let mut log = engine(0)?;
            log.append(1, b"good")?;
            log.append(1, b"bad")?;
            let position = log.index[1].position as usize;
            log.storage.cursor.get_mut()[position + damaged_byte] ^= 1;
            let mut window = FetchWindow::default();
            let mut dest = Vec::new();
            log.fetch_one_into(0, 4096, &mut dest, Some(window.bounded(100, 2)))?;
            assert!(matches!(
                log.fetch_one_into(1, 4096, &mut dest, Some(window.bounded(100, 1))),
                Err(Error::Corrupt { .. })
            ));
            assert_eq!(dest, b"good");
            assert!(log.poisoned);
        }
        Ok(())
    }

    #[test]
    fn grouped_preallocates_index_for_all_staged_writes() -> Result<(), Error> {
        let mut journal = engine(0)?;
        for value in 0u8..8 {
            let payload = [value];
            journal.stage(1, &payload, crc32c::crc32c(&payload), true)?;
            let required = journal.index.len() + journal.staged.len();
            let (index_len, index_capacity, queued, queue_capacity) = STAGE_RESERVATION_OBSERVATION
                .with(|observation| observation.get())
                .ok_or(Error::InvalidEntry)?;
            assert_eq!(index_len, journal.index.len());
            assert_eq!(queued + 1, journal.staged.len());
            assert_eq!(index_capacity, journal.index.capacity());
            assert_eq!(queue_capacity, journal.staged.capacity());
            assert!(
                index_capacity >= required,
                "index capacity {} is below {} committed and staged entries",
                index_capacity,
                required
            );
            assert!(
                queue_capacity > queued,
                "staging queue was full before the write"
            );
        }
        let capacity = journal.index.capacity();
        journal.storage.synchronize()?;
        for value in 0u64..8 {
            let result = journal.commit_staged()?;
            assert_eq!(
                (result.first_offset, result.next_offset),
                (value, value + 1)
            );
            assert_eq!(journal.index.capacity(), capacity);
        }
        let (mut recovered, recovery) = Engine::recover(journal.storage, 0, Limits::default())?;
        assert_eq!(recovery.next_offset, 8);
        let entries = recovered.fetch(0, 8, 1024)?;
        for (value, entry) in (0u8..8).zip(entries) {
            assert_eq!(entry.payload, [value]);
        }
        Ok(())
    }

    #[test]
    fn grouped_reservation_failures_leave_prior_stage_intact() -> Result<(), Error> {
        for fail_index in [true, false] {
            let mut journal = engine(0)?;
            journal.stage(1, b"a", crc32c::crc32c(b"a"), true)?;
            while !fail_index && journal.staged.len() < journal.staged.capacity() {
                assert!(journal.staged.len() < 32, "unexpected queue capacity");
                journal.stage(1, b"a", crc32c::crc32c(b"a"), true)?;
            }
            let pending = journal.staged.len();
            let bytes = journal.storage.cursor.get_ref().clone();
            if fail_index {
                INDEX_RESERVE_TEST_ERROR.with(|failure| failure.set(true));
            } else {
                assert_eq!(journal.staged.len(), journal.staged.capacity());
                STAGED_RESERVE_TEST_ERROR.with(|failure| failure.set(true));
            }
            assert!(matches!(
                journal.stage(1, b"b", crc32c::crc32c(b"b"), true),
                Err(Error::AllocationFailed)
            ));
            assert_eq!(*journal.storage.cursor.get_ref(), bytes);
            assert_eq!(journal.staged.len(), pending);
            assert_eq!(journal.index.len(), 0);
            assert!(!journal.poisoned);
            journal.storage.synchronize()?;
            for _ in 0..pending {
                journal.commit_staged()?;
            }
            let (mut recovered, outcome) = Engine::recover(journal.storage, 0, Limits::default())?;
            assert_eq!(outcome.next_offset, pending as u64);
            for entry in recovered.fetch(0, pending, 1024)? {
                assert_eq!(entry.payload, b"a");
            }
        }
        Ok(())
    }

    #[test]
    fn grouped_capacity_limit_rejects_before_write() -> Result<(), Error> {
        let limits = Limits::new(8, 4096, 3, 1024)?;
        let (mut journal, _) = Engine::recover(Faults::new(Vec::new()), 0, limits)?;
        for value in 0u8..3 {
            let payload = [value];
            journal.stage(1, &payload, crc32c::crc32c(&payload), true)?;
        }
        let bytes = journal.storage.cursor.get_ref().clone();
        assert!(matches!(
            journal.stage(1, b"x", crc32c::crc32c(b"x"), true),
            Err(Error::IndexBudgetExceeded)
        ));
        assert_eq!(*journal.storage.cursor.get_ref(), bytes);
        assert_eq!(journal.staged.len(), 3);
        assert!(!journal.poisoned);
        journal.storage.synchronize()?;
        for value in 0u64..3 {
            assert_eq!(journal.commit_staged()?.first_offset, value);
        }
        let (mut recovered, outcome) = Engine::recover(journal.storage, 0, limits)?;
        assert_eq!(outcome.next_offset, 3);
        let entries = recovered.fetch(0, 3, 1024)?;
        assert_eq!(entries.len(), 3);
        for (value, entry) in (0u8..3).zip(entries) {
            assert_eq!(entry.payload, [value]);
        }
        let mut index = Vec::new();
        assert!(matches!(
            reserve_index(&mut index, 3, usize::MAX),
            Err(Error::IndexBudgetExceeded)
        ));
        assert!(index.is_empty());
        Ok(())
    }

    #[test]
    fn grouped_rollback_then_sync_preserves_committed_file_order(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = ownership_test_dir("grouped-rollback")?;
        let path = dir.join("log");
        let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
        let mut tickets = Vec::new();
        for value in *b"abc" {
            let bytes = [value];
            tickets.push(journal.append_staged_grouped(1, &bytes, crc32c::crc32c(&bytes))?);
            assert_eq!(journal.entry_count(), 0);
        }
        let capacity = journal.inner.index.capacity();
        tickets[2].sync_data()?;
        assert_eq!(journal.commit_staged()?.first_offset, 0);
        assert_eq!(journal.inner.index.capacity(), capacity);
        assert_eq!(journal.unstage_last()?, 2);
        drop(tickets.pop());
        let bytes = *b"d";
        tickets.push(journal.append_staged_grouped(1, &bytes, crc32c::crc32c(&bytes))?);
        tickets[2].sync_data()?;
        assert_eq!(journal.commit_staged()?.first_offset, 1);
        assert_eq!(journal.commit_staged()?.first_offset, 2);
        assert_eq!(journal.inner.index.capacity(), capacity);
        drop(tickets);
        drop(journal);
        let (mut recovered, outcome) = Journal::open(&path, 0, Limits::default())?;
        assert_eq!(outcome.next_offset, 3);
        let entries = recovered.fetch(0, 3, 1024)?;
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.payload[0])
                .collect::<Vec<_>>(),
            b"abd"
        );
        drop(recovered);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn success_synchronizes_complete_bytes_before_return() {
        let mut journal = engine(7).unwrap();
        assert_eq!(journal.storage.synchronized.len(), 1);
        let result = journal.append(3, b"durable").unwrap();
        assert_eq!(result.first_offset, 7);
        assert_eq!(result.next_offset, 10);
        assert_eq!(journal.storage.synchronized.len(), 2);
        assert_eq!(
            journal.storage.synchronized[1],
            *journal.storage.cursor.get_ref()
        );
        assert_eq!(journal.index.len(), 1);
    }

    #[test]
    fn partial_header_and_payload_writes_poison_without_advancing() {
        for budget in [1, 7, 20, 31, ENTRY_HEADER, ENTRY_HEADER + 2] {
            let mut journal = engine(7).unwrap();
            journal.storage.write_budget = Some(budget);
            assert!(matches!(journal.append(3, b"partial"), Err(Error::Io(_))));
            assert!(journal.poisoned);
            assert_eq!(journal.next_offset, 7);
            assert_eq!(journal.file_bytes, FILE_HEADER as u64);
            assert!(journal.index.is_empty());
            assert_eq!(journal.storage.sync_attempts.get(), 1);
            assert!(matches!(
                journal.append(1, b"blocked"),
                Err(Error::Poisoned)
            ));
            assert!(matches!(journal.fetch(7, 1, 1024), Err(Error::Poisoned)));
            journal.storage.write_budget = None;
            let (mut recovered, outcome) =
                Engine::recover(journal.storage, 7, Limits::default()).unwrap();
            assert_eq!(outcome.truncated_bytes, budget as u64);
            assert_eq!(outcome.next_offset, 7);
            assert_eq!(recovered.append(1, b"retry").unwrap().first_offset, 7);
        }
    }

    #[test]
    fn zero_write_and_sync_failure_poison_with_ambiguous_recovery() {
        let mut journal = engine(0).unwrap();
        journal.storage.zero_write = true;
        assert!(
            matches!(journal.append(1, b"x"), Err(Error::Io(ref e)) if e.kind() == io::ErrorKind::WriteZero)
        );
        assert!(journal.poisoned);
        assert_eq!(journal.next_offset, 0);
        let mut journal = engine(0).unwrap();
        journal.storage.fail_sync = true;
        assert!(matches!(
            journal.append(2, b"written but unconfirmed"),
            Err(Error::Io(_))
        ));
        assert_eq!(journal.next_offset, 0);
        assert_eq!(journal.storage.synchronized.len(), 1);
        assert!(journal.poisoned);
        journal.storage.fail_sync = false;
        let (recovered, outcome) = Engine::recover(journal.storage, 0, Limits::default()).unwrap();
        assert_eq!(outcome.truncated_bytes, 0);
        assert_eq!(recovered.next_offset, 2);
        assert_eq!(recovered.index.len(), 1);
    }

    #[test]
    fn recovery_loops_through_partial_reads_and_interrupted_calls() {
        let mut storage = Faults::new(persisted().unwrap());
        storage.read_chunk = 3;
        storage.interruptions = 4;
        let (mut journal, outcome) = Engine::recover(storage, 7, Limits::default()).unwrap();
        assert_eq!(outcome.recovered_entries, 2);
        assert_eq!(outcome.next_offset, 12);
        assert_eq!(outcome.truncated_bytes, 0);
        let entries = journal.fetch(8, 2, 16 * 1024).unwrap();
        assert_eq!(entries[0].payload, vec![b'a'; 8201]);
        assert_eq!(entries[1].payload, b"next");
    }

    #[test]
    fn early_zero_read_does_not_become_a_successful_tail_repair() {
        let mut storage = Faults::new(persisted().unwrap());
        storage.read_budget = Some(FILE_HEADER + ENTRY_HEADER + 10);
        let truncations = storage.truncations.clone();
        assert!(
            matches!(Engine::recover(storage, 7, Limits::default()), Err(Error::Io(ref error)) if error.kind() == io::ErrorKind::UnexpectedEof)
        );
        assert_eq!(truncations.get(), 0);
    }

    #[test]
    fn tail_repair_truncate_and_sync_errors_never_report_success() {
        for fail_sync in [false, true] {
            let mut bytes = file_header(0).to_vec();
            bytes.extend_from_slice(&ENTRY_MAGIC[..3]);
            let mut storage = Faults::new(bytes);
            storage.fail_truncate = !fail_sync;
            storage.fail_sync = fail_sync;
            let truncations = storage.truncations.clone();
            let syncs = storage.sync_attempts.clone();
            assert!(matches!(
                Engine::recover(storage, 0, Limits::default()),
                Err(Error::Io(_))
            ));
            assert_eq!(truncations.get(), 1);
            assert_eq!(syncs.get(), usize::from(fail_sync));
        }
    }

    #[test]
    fn complete_recovery_sync_failure_never_reports_durable_state() {
        let mut storage = Faults::new(persisted().unwrap());
        storage.fail_sync = true;
        let syncs = storage.sync_attempts.clone();
        let truncations = storage.truncations.clone();
        assert!(matches!(
            Engine::recover(storage, 7, Limits::default()),
            Err(Error::Io(_))
        ));
        assert_eq!(syncs.get(), 1);
        assert_eq!(truncations.get(), 0);
    }

    #[test]
    fn valid_later_header_prevents_repair_after_interior_byte_loss() {
        let mut journal = engine(0).unwrap();
        journal.append(3, &[b'a'; 100]).unwrap();
        journal.append(2, b"later").unwrap();
        let bytes = journal.storage.cursor.into_inner();
        let mut damaged = bytes[..FILE_HEADER + ENTRY_HEADER + 2].to_vec();
        damaged.extend_from_slice(&bytes[FILE_HEADER + ENTRY_HEADER + 100..]);
        let storage = Faults::new(damaged);
        let truncations = storage.truncations.clone();
        assert!(matches!(
            Engine::recover(storage, 0, Limits::default()),
            Err(Error::Corrupt {
                kind: Corruption::InteriorTail,
                ..
            })
        ));
        assert_eq!(truncations.get(), 0);
    }

    #[test]
    fn header_length_bomb_fails_before_tail_allocation_or_repair() {
        let mut bytes = file_header(0).to_vec();
        bytes.extend_from_slice(&entry_header(Index {
            first_offset: 0,
            next_offset: 1,
            position: FILE_HEADER as u64,
            payload_len: u32::MAX,
            record_count: 1,
            checksum: 0,
            header_checksum: 0,
        }));
        let storage = Faults::new(bytes);
        let truncations = storage.truncations.clone();
        assert!(matches!(
            Engine::recover(storage, 0, Limits::default()),
            Err(Error::EntryTooLarge)
        ));
        assert_eq!(truncations.get(), 0);
    }

    #[test]
    fn bounded_index_capacity_and_rejections_never_write() {
        let limits = Limits::new(8, 4096, 7, 1024).unwrap();
        let (mut journal, _) = Engine::recover(Faults::new(Vec::new()), 0, limits).unwrap();
        for _ in 0..7 {
            journal.append(1, b"x").unwrap();
            assert!(journal.index.capacity() <= 7);
        }
        let bytes = journal.storage.cursor.get_ref().clone();
        assert!(matches!(
            journal.append(1, b"x"),
            Err(Error::IndexBudgetExceeded)
        ));
        assert_eq!(*journal.storage.cursor.get_ref(), bytes);
        assert_eq!(journal.storage.sync_attempts.get(), 8);
        assert!(!journal.poisoned);
    }

    #[test]
    fn corrupted_file_header_and_recovery_offset_overflow_fail_closed() {
        for length in 1..FILE_HEADER {
            assert!(matches!(
                Engine::recover(
                    Faults::new(file_header(0)[..length].to_vec()),
                    0,
                    Limits::default()
                ),
                Err(Error::Corrupt {
                    kind: Corruption::FileHeader,
                    ..
                })
            ));
        }
        let mut bytes = file_header(u64::MAX).to_vec();
        bytes.extend_from_slice(&entry_header(Index {
            first_offset: u64::MAX,
            next_offset: 0,
            position: FILE_HEADER as u64,
            payload_len: 1,
            record_count: 1,
            checksum: crc32c::crc32c(b"x"),
            header_checksum: 0,
        }));
        bytes.push(b'x');
        assert!(matches!(
            Engine::recover(Faults::new(bytes), u64::MAX, Limits::default()),
            Err(Error::Corrupt {
                kind: Corruption::Offset,
                ..
            })
        ));
    }

    #[test]
    fn record_crc_plus_prefix_matches_the_payload_checksum() {
        let mut payload = vec![0u8; batch::ATTRIBUTES + 4_096];
        for (i, byte) in payload.iter_mut().enumerate() {
            *byte = (i as u8).wrapping_mul(17).wrapping_add(3);
        }
        let suffix = crc32c::crc32c(&payload[batch::ATTRIBUTES..]);
        payload[batch::CRC..batch::ATTRIBUTES].copy_from_slice(&suffix.to_be_bytes());
        assert_eq!(
            checksum_reusing_record_crc(&payload, 1),
            crc32c::crc32c(&payload)
        );
        assert_eq!(
            checksum_reusing_record_crc(&payload, 2),
            crc32c::crc32c(&payload)
        );
        assert_eq!(
            checksum_reusing_record_crc(b"short", 1),
            crc32c::crc32c(b"short")
        );
        let mut first = batch_with_suffix(b"alpha-batch");
        let second = batch_with_suffix(b"beta-batch-bytes");
        first.extend_from_slice(&second);
        assert_eq!(
            checksum_reusing_record_crc(&first, 2),
            crc32c::crc32c(&first)
        );
    }

    fn batch_with_suffix(suffix: &[u8]) -> Vec<u8> {
        let mut payload = vec![0u8; batch::ATTRIBUTES + suffix.len()];
        payload[batch::ATTRIBUTES..].copy_from_slice(suffix);
        let batch_len = i32::try_from(payload.len() - batch::PREFIX).expect("batch length");
        payload[batch::LENGTH..batch::PREFIX].copy_from_slice(&batch_len.to_be_bytes());
        let crc = crc32c::crc32c(&payload[batch::ATTRIBUTES..]);
        payload[batch::CRC..batch::ATTRIBUTES].copy_from_slice(&crc.to_be_bytes());
        payload
    }

    #[test]
    fn staged_sync_commits_and_abort_poisons() -> Result<(), Error> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "partitionline-stage-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        let limits = Limits::default();
        let (mut first, _) = Journal::open(dir.join("a"), 0, limits)?;
        let (mut second, _) = Journal::open(dir.join("b"), 0, limits)?;
        let left = first.append_staged(1, b"left", crc32c::crc32c(b"left"))?;
        let right = second.append_staged(1, b"right", crc32c::crc32c(b"right"))?;
        let joined = std::thread::spawn(move || left.sync_data());
        right.sync_data()?;
        joined
            .join()
            .map_err(|_| std::io::Error::other("sync thread"))??;
        let committed = first.commit_staged()?;
        assert_eq!(committed.first_offset, 0);
        second.commit_staged()?;
        let fetched = first.fetch(0, 1, 1024)?;
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].payload, b"left");
        drop(first);
        drop(second);
        let (mut reopened, _) = Journal::open(dir.join("a"), 0, limits)?;
        let fetched = reopened.fetch(0, 1, 1024)?;
        assert_eq!(fetched[0].payload, b"left");
        let (mut aborted, _) = Journal::open(dir.join("c"), 0, limits)?;
        let file = aborted.append_staged(1, b"gone", crc32c::crc32c(b"gone"))?;
        aborted.abort_staged();
        assert!(aborted.is_poisoned());
        assert!(aborted.append(1, b"next").is_err());
        drop(aborted);
        drop(file);
        let (mut recovered, recovery) = Journal::open(dir.join("c"), 0, limits)?;
        assert_eq!(recovery.recovered_entries, 1);
        assert_eq!(recovered.fetch(0, 1, 1024)?[0].payload, b"gone");
        drop(reopened);
        drop(recovered);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn checkpoint_publication_survives_process_exit() -> Result<(), Box<dyn std::error::Error>> {
        const TEST: &str = "journal::tests::checkpoint_publication_survives_process_exit";
        if let Some(path) = std::env::var_os("PLB_JOURNAL_CHECKPOINT_PATH") {
            let (mut journal, _) = Journal::open(path, 0, Limits::default())?;
            journal.replace_with_snapshot(b"new")?;
            panic!("checkpoint failpoint did not exit");
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("pl-checkpoint-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        for phase in ["prepared", "renamed", "synced"] {
            let path = dir.join(phase);
            let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
            journal.append(1, b"old")?;
            drop(journal);
            let status = std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", TEST, "--nocapture"])
                .env("PLB_JOURNAL_CHECKPOINT_CRASH", phase)
                .env("PLB_JOURNAL_CHECKPOINT_PATH", &path)
                .status()?;
            assert_eq!(status.code(), Some(71), "{phase}");
            let (mut recovered, _) = Journal::open(&path, 0, Limits::default())?;
            let entries = recovered.fetch(0, 1, 1024)?;
            assert_eq!(
                entries[0].payload,
                if phase == "prepared" { b"old" } else { b"new" }
            );
            // A leftover temp file from a crash is reclaimed on the next roll.
            recovered.replace_with_snapshot(b"next")?;
            assert_eq!(recovered.fetch(0, 1, 1024)?[0].payload, b"next");
        }
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn checkpoint_preserves_exclusive_inode_ownership() -> Result<(), Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "pl-checkpoint-owner-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("log");
        let alias = dir.join("alias");
        let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
        for _ in 0..16 {
            journal.replace_with_snapshot(b"state")?;
            std::fs::hard_link(&path, &alias)?;
            assert!(matches!(
                Journal::open(&alias, 0, Limits::default()),
                Err(Error::AlreadyOpen)
            ));
            std::fs::remove_file(&alias)?;
        }
        drop(journal);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn checkpoint_refuses_a_symlink_at_its_reserved_temp_path(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "pl-checkpoint-symlink-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("log");
        let target = dir.join("untouched");
        File::create(&target)?.write_all(b"keep")?;
        let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
        journal.append(1, b"old")?;
        std::os::unix::fs::symlink(&target, dir.join("log.checkpoint.tmp"))?;
        assert!(matches!(
            journal.replace_with_snapshot(b"new"),
            Err(Error::ChangedFile)
        ));
        let mut content = Vec::new();
        File::open(&target)?.read_to_end(&mut content)?;
        assert_eq!(content, b"keep");
        assert_eq!(journal.fetch(0, 1, 1024)?[0].payload, b"old");
        drop(journal);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn checkpoint_preserves_a_temp_hard_link_to_an_open_journal(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "pl-checkpoint-alias-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("log");
        let other_path = dir.join("other");
        let temporary = dir.join("log.checkpoint.tmp");
        let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
        journal.append(1, b"old")?;
        let (mut other, _) = Journal::open(&other_path, 0, Limits::default())?;
        other.append(1, b"other")?;
        std::fs::hard_link(&other_path, &temporary)?;
        assert!(matches!(
            journal.replace_with_snapshot(b"new"),
            Err(Error::AlreadyOpen)
        ));
        assert!(temporary.exists());
        assert_eq!(other.fetch(0, 1, 1024)?[0].payload, b"other");
        assert_eq!(journal.fetch(0, 1, 1024)?[0].payload, b"old");
        drop(journal);
        drop(other);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn grouped_stages_share_one_sync_and_commit_in_order() -> Result<(), Error> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "partitionline-group-stage-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        let limits = Limits::default();
        let (mut log, _) = Journal::open(dir.join("log"), 0, limits)?;
        let first = log.append_staged(1, b"one", crc32c::crc32c(b"one"))?;
        let second = log.append_staged_grouped(2, b"two", crc32c::crc32c(b"two"))?;
        drop(first);
        second.sync_data()?;
        let committed = log.commit_staged()?;
        assert_eq!(committed.first_offset, 0);
        assert_eq!(committed.record_count, 1);
        let committed = log.commit_staged()?;
        assert_eq!(committed.first_offset, 1);
        assert_eq!(committed.record_count, 2);
        assert_eq!(log.next_offset(), 3);
        let mut dest = Vec::new();
        let view = log
            .fetch_one_into(1, 4096, &mut dest, None)?
            .expect("second grouped entry");
        assert_eq!(view.first_offset, 1);
        assert_eq!(view.record_count, 2);
        assert_eq!(&dest[..view.len], b"two");
        let only_second = log.fetch(1, 1, 4096)?;
        assert_eq!(only_second.len(), 1);
        assert_eq!(only_second[0].payload, b"two");
        let fetched = log.fetch(0, 2, 4096)?;
        assert_eq!(fetched.len(), 2);
        assert_eq!(fetched[0].payload, b"one");
        assert_eq!(fetched[1].payload, b"two");
        drop(log);
        drop(second);
        let (mut reopened, recovery) = Journal::open(dir.join("log"), 0, limits)?;
        assert_eq!(recovery.recovered_entries, 2);
        assert_eq!(reopened.next_offset(), 3);
        let fetched = reopened.fetch(0, 2, 4096)?;
        assert_eq!(fetched[0].payload, b"one");
        assert_eq!(fetched[1].payload, b"two");
        drop(reopened);

        let (mut undone, _) = Journal::open(dir.join("undo"), 0, limits)?;
        let kept = undone.append_staged(1, b"keep", crc32c::crc32c(b"keep"))?;
        let _dropped = undone.append_staged_grouped(1, b"drop", crc32c::crc32c(b"drop"))?;
        assert_eq!(undone.unstage_last()?, 1);
        kept.sync_data()?;
        let committed = undone.commit_staged()?;
        assert_eq!(committed.first_offset, 0);
        assert_eq!(committed.next_offset, 1);
        let fetched = undone.fetch(0, 2, 4096)?;
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].payload, b"keep");
        drop(undone);

        let (mut guarded, _) = Journal::open(dir.join("guard"), 0, limits)?;
        let _held = guarded.append_staged(1, b"a", crc32c::crc32c(b"a"))?;
        assert!(guarded
            .append_staged(1, b"b", crc32c::crc32c(b"b"))
            .is_err());
        assert!(guarded.is_poisoned());
        drop(guarded);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn length_is_rechecked_after_invalidation() {
        let dir = std::env::temp_dir().join(format!(
            "pl-journal-length-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("log");
        let (mut journal, _) = Journal::open(&path, 0, Limits::default()).unwrap();
        journal.append(1, b"one").unwrap();
        journal.append(1, b"two").unwrap();
        let mut dest = Vec::new();
        let first = journal
            .fetch_one_into(0, 4096, &mut dest, None)
            .unwrap()
            .unwrap();
        assert_eq!(&dest[..first.len], b"one");
        let second = journal
            .fetch_one_into(1, 4096, &mut dest, None)
            .unwrap()
            .unwrap();
        assert_eq!(&dest[first.len..first.len + second.len], b"two");
        let mut external = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        std::io::Write::write_all(&mut external, b"xxx").unwrap();
        external.sync_all().unwrap();
        let cached = journal
            .fetch_one_into(0, 4096, &mut Vec::new(), None)
            .unwrap();
        assert_eq!(cached.unwrap().len, 3);
        journal.invalidate_length_observation();
        assert!(matches!(
            journal.fetch_one_into(0, 4096, &mut Vec::new(), None),
            Err(Error::ChangedFile)
        ));
        assert!(journal.is_poisoned());
        drop(journal);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn checkpoint_namespace_error_requires_reopen_but_preparation_error_does_not(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "pl-checkpoint-namespace-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        for phase in ["prepared", "rename", "renamed"] {
            let path = dir.join(phase);
            let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
            journal.append(1, b"old")?;
            fail_checkpoint_once_at(phase);
            assert!(matches!(
                journal.replace_with_snapshot(b"new"),
                Err(Error::Io(_))
            ));
            assert!(matches!(
                Journal::open(&path, 0, Limits::default()),
                Err(Error::AlreadyOpen)
            ));
            if phase == "prepared" {
                assert!(!journal.is_poisoned());
                assert_eq!(journal.fetch(0, 1, 1024)?[0].payload, b"old");
                journal.append(1, b"later")?;
            } else {
                assert!(journal.is_poisoned());
                assert!(matches!(journal.fetch(0, 1, 1024), Err(Error::Poisoned)));
                assert!(matches!(journal.append(1, b"later"), Err(Error::Poisoned)));
            }
            drop(journal);
            let (mut reopened, _) = Journal::open(&path, 0, Limits::default())?;
            assert_eq!(
                reopened.fetch(0, 1, 1024)?[0].payload,
                if phase == "prepared" { b"old" } else { b"new" }
            );
            reopened.replace_with_snapshot(b"retry")?;
            assert_eq!(reopened.fetch(0, 1, 1024)?[0].payload, b"retry");
        }
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn checkpoint_replacement_preserves_permissions_before_publication(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("pl-checkpoint-mode-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        // The execute bit makes a lost mode observable under every process
        // umask: a newly created ordinary file never acquires that bit.
        for mode in [0o600, 0o700, 0o4700, 0o2700] {
            let path = dir.join(format!("mode-{mode:o}"));
            let temporary = dir.join(format!("mode-{mode:o}.checkpoint.tmp"));
            let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
            journal.append(1, b"old")?;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))?;
            assert_eq!(
                std::fs::metadata(&path)?.permissions().mode() & 0o7777,
                mode
            );
            fail_checkpoint_once_at("prepared");
            assert!(matches!(
                journal.replace_with_snapshot(b"private-prepared"),
                Err(Error::Io(_))
            ));
            assert!(!journal.is_poisoned());
            assert_eq!(journal.fetch(0, 1, 1024)?[0].payload, b"old");
            assert_eq!(
                std::fs::metadata(&temporary)?.permissions().mode() & 0o7777,
                mode,
                "temporary replacement mode {mode:o}"
            );
            journal.append(1, b"still-usable")?;
            // An ordinary source write can clear set-ID bits for an
            // unprivileged owner. Establish the intended publication mode
            // again after proving the failed preparation left writes usable.
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))?;
            assert_eq!(
                std::fs::metadata(&path)?.permissions().mode() & 0o7777,
                mode
            );
            journal.replace_with_snapshot(b"private-published")?;
            assert_eq!(
                std::fs::metadata(&path)?.permissions().mode() & 0o7777,
                mode
            );
            assert_eq!(journal.fetch(0, 1, 1024)?[0].payload, b"private-published");
            drop(journal);
            let (mut reopened, _) = Journal::open(&path, 0, Limits::default())?;
            assert_eq!(
                std::fs::metadata(&path)?.permissions().mode() & 0o7777,
                mode
            );
            assert_eq!(reopened.fetch(0, 1, 1024)?[0].payload, b"private-published");
        }
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn checkpoint_file_sync_error_does_not_publish_the_replacement(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "pl-checkpoint-file-sync-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        for phase in ["checkpoint-permissions-sync", "snapshot-sync"] {
            let path = dir.join(phase);
            let (mut journal, _) = Journal::open(&path, 0, Limits::default())?;
            journal.append(1, b"old")?;
            fail_checkpoint_once_at(phase);
            assert!(matches!(
                journal.replace_with_snapshot(b"not-published"),
                Err(Error::Io(_))
            ));
            assert!(!journal.is_poisoned());
            assert_eq!(journal.fetch(0, 1, 1024)?[0].payload, b"old");
            assert!(matches!(
                Journal::open(&path, 0, Limits::default()),
                Err(Error::AlreadyOpen)
            ));
            if phase == "checkpoint-permissions-sync" {
                let temporary = dir.join(format!("{phase}.checkpoint.tmp"));
                assert_eq!(std::fs::metadata(temporary)?.len(), 0);
            }
            journal.append(1, b"still-usable")?;
            journal.replace_with_snapshot(b"retry")?;
            assert_eq!(journal.fetch(0, 1, 1024)?[0].payload, b"retry");
        }
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
}
