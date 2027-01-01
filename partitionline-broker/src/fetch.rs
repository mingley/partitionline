//! Bounded ordinary persisted Fetch4–6 and ListOffsets1–3.
//!
//! [`crate::metadata::Router::open_with_read_store`] explicitly selects the
//! read/write profile. The Produce-only and metadata-only profiles stay separate.
//! Snapshot reads, catalog identity resolution and record work run on the same
//! blocking actor as append/delete. Long polling waits outside that actor while
//! retaining bounded data admission. No incremental sessions, replica reads,
//! transactions or replication are implemented. The explicit retention profile
//! shares durable logical starts with these reads. Ordinary-only writes
//! make last-stable-offset equal high-watermark; read-committed has no aborts.
//!
//! Whole batches are returned, including a containing batch for an interior
//! offset. The first nonempty batch may exceed request/partition byte limits,
//! but never the configured response ceiling. Scan exhaustion fails explicitly;
//! it cannot become a false timestamp miss or silently skip retained records.

use crate::{catalog::Catalog, journal, metadata, partition, produce, protocol, records};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

/// Explicit composed ordinary read/write advertisement; not the Produce-only one.
pub static DATA_API_VERSIONS: [protocol::ApiVersion; 8] = [
    protocol::ApiVersion {
        api_key: 0,
        min_version: 3,
        max_version: 13,
    },
    protocol::ApiVersion {
        api_key: 1,
        min_version: 4,
        max_version: 6,
    },
    protocol::ApiVersion {
        api_key: 2,
        min_version: 1,
        max_version: 3,
    },
    protocol::IMPLEMENTED_API_VERSIONS[0],
    protocol::IMPLEMENTED_API_VERSIONS[1],
    protocol::IMPLEMENTED_API_VERSIONS[2],
    protocol::IMPLEMENTED_API_VERSIONS[3],
    metadata::DESCRIBE_CLUSTER,
];

/// How ListOffsets v1–3 handles repeated keys and invalid selectors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ListOffsetsMode {
    /// Preserve ordered replies for earliest and latest in one topic block.
    /// Partitionline clients through 0.2.0 can depend on this extension.
    #[default]
    Legacy,
    /// Group by topic, returning INVALID_REQUEST once per repeated partition.
    /// Reject unsupported selectors before looking up the partition.
    Kafka,
}

/// Positive scan-work, long-poll and retained read input/output bounds.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    scan_bytes: usize,
    scan_entries: usize,
    wait_ms: u32,
    retained_bytes: usize,
}
impl Limits {
    /// Validate bytes1..=64MiB, entries1..=65536 and wait1..=600000ms.
    ///
    /// Bytes count fetched journal payloads, entries count complete journal
    /// inputs. A read that cannot fit fails before its payload is allocated.
    pub fn new(scan_bytes: usize, scan_entries: usize, wait_ms: u32) -> Result<Self, Error> {
        if !(1..=64 * 1024 * 1024).contains(&scan_bytes)
            || !(1..=65_536).contains(&scan_entries)
            || !(1..=600_000).contains(&wait_ms)
        {
            return Err(Error::InvalidLimits);
        }
        Ok(Self {
            scan_bytes,
            scan_entries,
            wait_ms,
            retained_bytes: 1024 * 1024 * 1024,
        })
    }
    /// Maximum journal payload bytes visited per snapshot, across all partitions.
    pub fn max_scan_bytes(self) -> usize {
        self.scan_bytes
    }
    /// Maximum journal entries visited per snapshot, across all partitions.
    pub fn max_scan_entries(self) -> usize {
        self.scan_entries
    }
    /// Maximum admitted long-poll time, measured from initial admission.
    pub fn max_wait(self) -> Duration {
        Duration::from_millis(u64::from(self.wait_ms))
    }
    /// Set the logical input/output admission budget, 1 byte..=1 GiB.
    ///
    /// Router startup requires admission count times (maximum request plus
    /// maximum response bytes) to fit this ceiling. Waiting inputs and completed
    /// unconsumed snapshots share those permits. Data commands retain a permit
    /// while their request or reply is actor-owned, including after caller
    /// cancellation. Limits use logical request and response lengths; `Vec`
    /// capacity can be larger. `Handler::exchange_request` accepts a spare
    /// `Vec` supplied by the caller without checking its size against this
    /// budget. Cached actor buffers, parser metadata, allocator overhead,
    /// transport/caller ownership and process RSS are outside this ceiling.
    pub fn with_retained_bytes(mut self, bytes: usize) -> Result<Self, Error> {
        if !(1..=1024 * 1024 * 1024).contains(&bytes) {
            return Err(Error::InvalidLimits);
        }
        self.retained_bytes = bytes;
        Ok(self)
    }
    /// Configured read input/output admission budget, default 1 GiB.
    pub fn max_retained_bytes(self) -> usize {
        self.retained_bytes
    }
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            scan_bytes: 16 * 1024 * 1024,
            scan_entries: 65_536,
            wait_ms: 60_000,
            retained_bytes: 1024 * 1024 * 1024,
        }
    }
}

/// Structural/resource failures close the affected connection without partial bytes.
#[derive(Debug)]
pub enum Error {
    /// Invalid positive local scan/wait bounds.
    InvalidLimits,
    /// Header/body failed complete bounded schema parsing.
    Protocol(protocol::Error),
    /// Aggregate topic/partition count exceeded its configured/byte bound.
    RequestCount,
    /// Scan work cannot complete inside configured byte/entry limits.
    ScanLimit,
    /// Complete response cannot fit the hard configured output ceiling.
    ResponseLimit,
    /// A bounded allocation failed.
    Allocation,
    /// A previously validated stored batch has an inconsistent projection.
    StoredRecords,
    /// Request was canceled or the actor is stopping.
    Canceled,
}
impl From<protocol::Error> for Error {
    fn from(value: protocol::Error) -> Self {
        Self::Protocol(value)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "fetch: {self:?}")
    }
}
impl std::error::Error for Error {}

// The input is immutable across retries. Keep initial catalog misses by
// request position, so creating a topic cannot add it to a delayed Fetch.
pub(crate) enum ReadMode {
    Initial(ListOffsetsMode),
    Retry(Vec<bool>),
    /// A retry that reads every record on the actor, after a planned read failed.
    InPlace(Vec<bool>),
}

impl Default for ReadMode {
    fn default() -> Self {
        Self::Initial(ListOffsetsMode::default())
    }
}

/// Responses of at least this size are worth reusing for a planned read.
pub(crate) const LARGE_RESPONSE: usize = 32 * 1024;

pub(crate) struct Snapshot {
    pub(crate) missing: Vec<bool>,
    /// The whole response, except for the records in `reads`.
    pub(crate) response: Vec<u8>,
    /// Large reads left for [`Snapshot::read`], with their place in `response`.
    pub(crate) reads: Vec<(usize, journal::PlannedRead)>,
    pub(crate) record_bytes: usize,
    pub(crate) minimum_bytes: usize,
    pub(crate) wait: Duration,
    pub(crate) immediate: bool,
}
impl Snapshot {
    /// Read the planned records into a complete response.
    ///
    /// `None` means a read failed or the bytes changed. Fetching again with
    /// [`ReadMode::InPlace`] finds the damaged partition and reports it.
    ///
    /// `out` is an earlier response. Its bytes are overwritten rather than
    /// cleared, because clearing a megabyte costs as much as copying it.
    pub(crate) fn read(self, mut out: Vec<u8>) -> Option<Vec<u8>> {
        let records = self.reads.iter().map(|(_, read)| read.bytes).sum::<usize>();
        let slack = self
            .reads
            .iter()
            .map(|(_, read)| read.room() - read.bytes)
            .max()
            .unwrap_or(0);
        let length = self.response.len() + records;
        out.try_reserve_exact((length + slack).saturating_sub(out.len()))
            .ok()?;
        out.resize(length + slack, 0);
        let (mut from, mut to) = (0, 0);
        for (at, read) in &self.reads {
            let fixed = self.response.get(from..*at)?;
            out.get_mut(to..to + fixed.len())?.copy_from_slice(fixed);
            to += fixed.len();
            if !read.read(out.get_mut(to..)?) {
                return None;
            }
            to += read.bytes;
            from = *at;
        }
        let fixed = self.response.get(from..)?;
        out.get_mut(to..length)?.copy_from_slice(fixed);
        out.truncate(length);
        Some(out)
    }
}
#[derive(Clone, Copy)]
struct Part {
    index: i32,
    offset: i64,
    maximum: i32,
}
struct Topic<'a> {
    name: &'a str,
    parts: List<Part>,
}
struct Request<'a> {
    replica: i32,
    wait: i32,
    minimum: i32,
    maximum: i32,
    isolation: u8,
    topics: List<Topic<'a>>,
    partition_count: usize,
}

/// One fetch slot stays inline. Several slots own a vector.
enum List<T> {
    Empty,
    One(T),
    Many(Vec<T>),
}

impl<T> List<T> {
    fn as_slice(&self) -> &[T] {
        match self {
            Self::Empty => &[],
            Self::One(item) => std::slice::from_ref(item),
            Self::Many(items) => items,
        }
    }

    fn as_mut_slice(&mut self) -> &mut [T] {
        match self {
            Self::Empty => &mut [],
            Self::One(item) => std::slice::from_mut(item),
            Self::Many(items) => items,
        }
    }

    fn push(&mut self, item: T) {
        match self {
            Self::Many(items) => items.push(item),
            Self::Empty => *self = Self::One(item),
            Self::One(_) => {
                let Self::One(first) = std::mem::replace(self, Self::Empty) else {
                    return;
                };
                *self = Self::Many(vec![first, item]);
            }
        }
    }
}

impl<T> std::ops::Deref for List<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T> std::ops::DerefMut for List<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl<'a, T> IntoIterator for &'a List<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}

fn exact_list<T>(count: usize) -> Result<List<T>, Error> {
    if count <= 1 {
        Ok(List::Empty)
    } else {
        Ok(List::Many(reserved(count)?))
    }
}
fn reserved<T>(count: usize) -> Result<Vec<T>, Error> {
    let mut value = Vec::new();
    value
        .try_reserve_exact(count)
        .map_err(|_| Error::Allocation)?;
    Ok(value)
}
fn parse<'a>(
    key: i16,
    version: i16,
    body: &'a [u8],
    common: &metadata::Config,
    maximum_parts: usize,
) -> Result<Request<'a>, Error> {
    let mut reader = Reader { bytes: body };
    let replica = reader.i32()?;
    let (wait, minimum, maximum) = if key == 1 {
        (reader.i32()?, reader.i32()?, reader.i32()?)
    } else {
        (0, 0, 0)
    };
    let isolation = if key == 1 || version >= 2 {
        reader.byte()?
    } else {
        0
    };
    let count = reader.count(common.max_topics, 6)?;
    let mut topics = exact_list(count)?;
    let mut total = 0usize;
    for _ in 0..count {
        let name = reader.string()?;
        let count = reader.count(
            maximum_parts,
            if key == 2 {
                12
            } else if version >= 5 {
                24
            } else {
                16
            },
        )?;
        total = total.checked_add(count).ok_or(Error::RequestCount)?;
        if total > maximum_parts {
            return Err(Error::RequestCount);
        }
        let mut parts = exact_list(count)?;
        for _ in 0..count {
            let index = reader.i32()?;
            let offset = reader.i64()?;
            if key == 1 && version >= 5 {
                let _ = reader.i64()?;
            }
            let maximum = if key == 1 { reader.i32()? } else { 0 };
            parts.push(Part {
                index,
                offset,
                maximum,
            });
        }
        topics.push(Topic { name, parts });
    }
    if !reader.bytes.is_empty() {
        return Err(protocol::Error::TrailingBytes.into());
    }
    Ok(Request {
        replica,
        wait,
        minimum,
        maximum,
        isolation,
        topics,
        partition_count: total,
    })
}

struct Reader<'a> {
    bytes: &'a [u8],
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        let value = self.bytes.get(..n).ok_or(protocol::Error::Truncated)?;
        self.bytes = &self.bytes[n..];
        Ok(value)
    }
    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }
    fn i16(&mut self) -> Result<i16, Error> {
        Ok(i16::from_be_bytes(
            self.take(2)?
                .try_into()
                .map_err(|_| protocol::Error::Truncated)?,
        ))
    }
    fn i32(&mut self) -> Result<i32, Error> {
        Ok(i32::from_be_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| protocol::Error::Truncated)?,
        ))
    }
    fn i64(&mut self) -> Result<i64, Error> {
        Ok(i64::from_be_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| protocol::Error::Truncated)?,
        ))
    }
    fn string(&mut self) -> Result<&'a str, Error> {
        let count = usize::try_from(self.i16()?).map_err(|_| protocol::Error::InvalidLength)?;
        Ok(std::str::from_utf8(self.take(count)?).map_err(|_| protocol::Error::InvalidUtf8)?)
    }
    fn count(&mut self, maximum: usize, minimum: usize) -> Result<usize, Error> {
        let count = usize::try_from(self.i32()?).map_err(|_| protocol::Error::InvalidLength)?;
        if count > maximum || count > self.bytes.len() / minimum {
            return Err(Error::RequestCount);
        }
        Ok(count)
    }
}

struct Writer {
    bytes: Vec<u8>,
    maximum: usize,
}
impl Writer {
    /// Spare bytes kept after a header write so the next field does not
    /// double a buffer that is already full of record bytes.
    const HEADER_SLACK: usize = 256;

    fn new(fixed: usize, maximum: usize, mut bytes: Vec<u8>) -> Result<Self, Error> {
        if fixed > maximum {
            return Err(Error::ResponseLimit);
        }
        bytes.clear();
        if bytes.capacity() < fixed {
            bytes
                .try_reserve_exact(fixed - bytes.len())
                .map_err(|_| Error::Allocation)?;
        }
        Ok(Self { bytes, maximum })
    }
    fn reserve_bytes(&mut self, length: usize) -> Result<(), Error> {
        if self
            .bytes
            .len()
            .checked_add(length)
            .is_none_or(|n| n > self.maximum)
        {
            return Err(Error::ResponseLimit);
        }
        let spare = self.bytes.capacity().saturating_sub(self.bytes.len());
        if spare < length {
            let room = self.maximum.saturating_sub(self.bytes.len());
            let need = length.saturating_sub(spare);
            // Vec reserves relative to length, so include the existing spare
            // capacity as well as the desired capacity growth.
            let additional = spare.saturating_add(need.max(Self::HEADER_SLACK)).min(room);
            if additional > 0 {
                self.bytes
                    .try_reserve_exact(additional)
                    .map_err(|_| Error::Allocation)?;
            }
        }
        Ok(())
    }
    fn bytes(&mut self, value: &[u8]) -> Result<(), Error> {
        self.reserve_bytes(value.len())?;
        self.bytes.extend_from_slice(value);
        Ok(())
    }
    fn i16(&mut self, value: i16) -> Result<(), Error> {
        self.bytes(&value.to_be_bytes())
    }
    fn i32(&mut self, value: i32) -> Result<(), Error> {
        self.bytes(&value.to_be_bytes())
    }
    fn i64(&mut self, value: i64) -> Result<(), Error> {
        self.bytes(&value.to_be_bytes())
    }
    fn count(&mut self, value: usize) -> Result<(), Error> {
        self.i32(i32::try_from(value).map_err(|_| Error::ResponseLimit)?)
    }
    fn string(&mut self, value: &str) -> Result<(), Error> {
        self.i16(i16::try_from(value.len()).map_err(|_| Error::ResponseLimit)?)?;
        self.bytes(value.as_bytes())
    }
    fn fetch_error(&mut self, version: i16, index: i32, error: i16) -> Result<(), Error> {
        // v4 and v5 predate KAFKA_STORAGE_ERROR. Map at the wire boundary
        // so open, bound validation and late read failures all agree.
        let code = if version <= 5 && error == 56 {
            6i16
        } else {
            error
        };
        self.i32(index)?;
        self.i16(code)?;
        self.i64(-1)?;
        self.i64(-1)?;
        if version >= 5 {
            self.i64(-1)?;
        }
        self.i32(0)?;
        self.i32(0)
    }
    fn patch_length(&mut self, position: usize, length: usize) -> Result<(), Error> {
        self.bytes
            .get_mut(position..position + 4)
            .ok_or(Error::StoredRecords)?
            .copy_from_slice(
                &i32::try_from(length)
                    .map_err(|_| Error::ResponseLimit)?
                    .to_be_bytes(),
            );
        Ok(())
    }
}
struct Budget {
    bytes: usize,
    entries: usize,
}
impl Budget {
    fn read_into(
        &mut self,
        store: &mut produce::Store,
        log: Option<produce::OpenLog>,
        offset: i64,
        dest: &mut Vec<u8>,
        window: Option<(&mut journal::FetchWindow, usize, i64)>,
        active: &impl Fn() -> Result<(), Error>,
    ) -> Result<Result<Option<journal::PayloadView>, i16>, Error> {
        if self.entries == 0 || self.bytes == 0 {
            return Err(Error::ScanLimit);
        }
        let remaining = crate::segments::Work {
            bytes: self.bytes,
            entries: self.entries,
        };
        let mut stopped = None;
        let mut keep_reading = || {
            stopped = active().err();
            stopped.is_none()
        };
        let ahead = window.map(|(window, maximum, watermark)| partition::FetchRead {
            window,
            maximum,
            watermark,
            keep_reading: &mut keep_reading,
        });
        let result = store.read_entry_at(log, offset, remaining, dest, ahead);
        if let Some(error) = stopped {
            return Err(error);
        }
        let (view, work) = match result {
            Ok(value) => value,
            Err(partition::Error::Storage(journal::Error::FetchBudgetExceeded)) => {
                return Err(Error::ScanLimit)
            }
            Err(partition::Error::Segments(crate::segments::Error::ScanBudget)) => {
                return Err(Error::ScanLimit)
            }
            Err(_) => return Ok(Err(56)),
        };
        self.bytes = self.bytes.checked_sub(work.bytes).ok_or(Error::ScanLimit)?;
        self.entries = self
            .entries
            .checked_sub(work.entries)
            .ok_or(Error::ScanLimit)?;
        Ok(Ok(view))
    }
}
fn fixed_size(request: &Request<'_>, key: i16, version: i16) -> Result<usize, Error> {
    request.topics.iter().try_fold(
        if key == 1 || version >= 2 { 12usize } else { 8 },
        |sum, topic| {
            let part = if key == 2 {
                22usize
            } else if version >= 5 {
                38
            } else {
                30
            };
            sum.checked_add(6)
                .and_then(|n| n.checked_add(topic.name.len()))
                .and_then(|n| {
                    topic
                        .parts
                        .len()
                        .checked_mul(part)
                        .and_then(|p| n.checked_add(p))
                })
                .ok_or(Error::ResponseLimit)
        },
    )
}
#[cfg(test)]
fn name_repeats<'a>(names: impl IntoIterator<Item = &'a str>, name: &str) -> bool {
    let mut seen = false;
    for candidate in names {
        if candidate == name {
            if seen {
                return true;
            }
            seen = true;
        }
    }
    false
}

fn parts_increase(parts: &[Part]) -> bool {
    let mut previous = None;
    for part in parts {
        if previous.is_some_and(|earlier| part.index <= earlier) {
            return false;
        }
        previous = Some(part.index);
    }
    true
}

fn short_repeated_partitions(parts: &[Part]) -> [bool; 16] {
    let mut repeated = [false; 16];
    let mut indexes = [0i32; 16];
    let mut filled = [false; 16];
    for (index, part) in parts.iter().enumerate().take(16) {
        for prior in 0..index {
            let same = filled.get(prior).copied().unwrap_or(false)
                && indexes.get(prior).copied() == Some(part.index);
            if !same {
                continue;
            }
            if let Some(flag) = repeated.get_mut(index) {
                *flag = true;
            }
            if let Some(flag) = repeated.get_mut(prior) {
                *flag = true;
            }
        }
        if let Some(slot) = indexes.get_mut(index) {
            *slot = part.index;
        }
        if let Some(flag) = filled.get_mut(index) {
            *flag = true;
        }
    }
    repeated
}

#[cfg(test)]
fn index_repeats(parts: &[Part], index: i32) -> bool {
    let mut seen = false;
    for part in parts {
        if part.index == index {
            if seen {
                return true;
            }
            seen = true;
        }
    }
    false
}

fn repeated_partition_indexes(parts: &[Part]) -> HashSet<i32> {
    if parts.len() < 2 {
        return HashSet::new();
    }
    // A strictly increasing list cannot repeat, which is the ordinary fetch.
    let mut previous = None;
    let mut ascending = true;
    for part in parts {
        if previous.is_some_and(|earlier| part.index <= earlier) {
            ascending = false;
            break;
        }
        previous = Some(part.index);
    }
    if ascending {
        return HashSet::new();
    }
    let mut counts: HashMap<i32, usize> = HashMap::new();
    let mut repeated = HashSet::new();
    for part in parts {
        let count = counts.entry(part.index).or_insert(0);
        *count = count.saturating_add(1);
        if *count > 1 {
            let _ = repeated.insert(part.index);
        }
    }
    repeated
}

// Validate all original counts and trailing bytes in parse() first. Fold
// nonempty fragments before sizing the response or accessing any journal.
// Keep the ordinary single-topic, sorted-partition request allocation-free here.
fn canonical_offsets(
    topics: &mut List<Topic<'_>>,
    active: &impl Fn() -> Result<(), Error>,
) -> Result<HashSet<(usize, i32)>, Error> {
    if matches!(topics, List::One(topic) if topic.parts.is_empty()) {
        *topics = List::Empty;
    }
    if let List::Many(rows) = topics {
        let mut slots = HashMap::new();
        slots
            .try_reserve(rows.len())
            .map_err(|_| Error::Allocation)?;
        let mut grouped: Vec<Topic<'_>> = reserved(rows.len())?;
        for row in rows.drain(..) {
            active()?;
            if row.parts.is_empty() {
                continue;
            }
            let slot = *slots.entry(row.name).or_insert(grouped.len());
            if let Some(existing) = grouped.get_mut(slot) {
                let parts = &mut existing.parts;
                if let List::Many(items) = parts {
                    items
                        .try_reserve(row.parts.len())
                        .map_err(|_| Error::Allocation)?;
                    items.extend_from_slice(&row.parts);
                } else {
                    let mut items = reserved(parts.len() + row.parts.len())?;
                    items.extend_from_slice(parts);
                    items.extend_from_slice(&row.parts);
                    *parts = List::Many(items);
                }
            } else {
                grouped.push(row);
            }
        }
        *rows = grouped;
    }

    let mut repeats = HashSet::new();
    for (slot, topic) in topics.iter_mut().enumerate() {
        let List::Many(parts) = &mut topic.parts else {
            continue;
        };
        active()?;
        if parts_increase(parts) {
            continue;
        }
        let mut seen = HashSet::new();
        seen.try_reserve(parts.len())
            .map_err(|_| Error::Allocation)?;
        repeats
            .try_reserve(parts.len() / 2)
            .map_err(|_| Error::Allocation)?;
        parts.retain(|part| {
            let first = seen.insert(part.index);
            if !first {
                let _ = repeats.insert((slot, part.index));
            }
            first
        });
    }
    Ok(repeats)
}

fn selected<'a>(
    named: Option<&'a crate::catalog::Topic>,
    part: &Part,
    repeated: bool,
    sole_topic: bool,
    invalid: bool,
    kafka_offsets: bool,
) -> Result<&'a crate::catalog::Topic, i16> {
    if invalid || repeated || !sole_topic {
        return Err(42);
    }
    if kafka_offsets && part.offset < -2 {
        return Err(35);
    }
    let target = named.ok_or(3i16)?;
    if part.index < 0 || part.index as u32 >= target.partition_count() {
        return Err(3);
    }
    Ok(target)
}
/// A log start past the high watermark is storage corruption, not a reset hint.
fn stored_log_error(error: i16, log_start: i64, watermark: i64) -> i16 {
    if error == 0 && log_start > watermark {
        56
    } else {
        error
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListQuery {
    Latest,
    Earliest,
    MaxTimestamp,
    TieredEnd,
    Timestamp(i64),
}

fn list_query(timestamp: i64) -> ListQuery {
    match timestamp {
        -1 => ListQuery::Latest,
        -2 | -4 => ListQuery::Earliest,
        -3 => ListQuery::MaxTimestamp,
        -5 => ListQuery::TieredEnd,
        other => ListQuery::Timestamp(other),
    }
}

/// A batch is unstable when it starts at the high watermark or extends past it.
fn batch_crosses_watermark(base_offset: i64, next_offset: i64, watermark: i64) -> bool {
    base_offset >= watermark || next_offset > watermark
}

fn offset_in_log(offset: i64, log_start: i64, watermark: i64) -> bool {
    offset >= log_start && offset < watermark
}

/// Highest timestamp, and the earliest offset when that timestamp is tied.
///
/// Kafka `MemoryRecordsBuilder.recordWritten` updates the max-timestamp offset
/// only when the new timestamp is strictly greater.
fn earlier_max_offset(current: Option<(i64, i64)>, timestamp: i64, offset: i64) -> (i64, i64) {
    match current {
        Some((time, at)) if timestamp < time || (timestamp == time && offset >= at) => (time, at),
        _ => (timestamp, offset),
    }
}

fn observe_max(
    batch: records::Batch<'_>,
    log_start: i64,
    watermark: i64,
    active: &impl Fn() -> Result<(), Error>,
) -> Result<Option<(i64, i64)>, Error> {
    let mut best = None;
    for record in batch.records() {
        active()?;
        let record = record.map_err(|_| Error::StoredRecords)?;
        if !offset_in_log(record.offset, log_start, watermark) {
            continue;
        }
        best = Some(earlier_max_offset(best, record.timestamp, record.offset));
    }
    Ok(best)
}
fn first_timestamp(
    batch: records::Batch<'_>,
    wanted: i64,
    log_start: i64,
    watermark: i64,
    active: &impl Fn() -> Result<(), Error>,
) -> Result<Option<(i64, i64)>, Error> {
    if batch.max_timestamp < wanted {
        return Ok(None);
    }
    for record in batch.records() {
        active()?;
        let record = record.map_err(|_| Error::StoredRecords)?;
        if offset_in_log(record.offset, log_start, watermark) && record.timestamp >= wanted {
            return Ok(Some((record.timestamp, record.offset)));
        }
    }
    Ok(None)
}

fn stored_records(
    payload: &[u8],
    first_offset: u64,
    record_count: u32,
) -> Result<(records::ReadSummary<'_>, i64), Error> {
    let first = i64::try_from(first_offset).map_err(|_| Error::StoredRecords)?;
    let next = first
        .checked_add(i64::from(record_count))
        .filter(|next| *next > first)
        .ok_or(Error::StoredRecords)?;
    // `read_into` already matched this entry and poisoned the partition if the
    // bytes were not the assigned batches. Project those batches directly.
    let records = usize::try_from(record_count).map_err(|_| Error::StoredRecords)?;
    let checked = records::trust_stored(payload, first, next, records);
    Ok((checked, next))
}

pub(crate) fn process(
    catalog: &Catalog,
    store: &mut produce::Store,
    input: &[u8],
    common: &metadata::Config,
    limits: Limits,
    mode: ReadMode,
    active: impl Fn() -> Result<(), Error>,
) -> Result<Snapshot, Error> {
    active()?;
    store.begin_read();
    let (header, body) = protocol::RequestHeader::parse(input, 1, common.protocol_limits)?;
    let key = header.api_key;
    let version = header.api_version;
    let mut request = parse(key, version, body, common, store.max_partitions())?;
    let in_place = matches!(mode, ReadMode::InPlace(_));
    let mut reads: Vec<(usize, journal::PlannedRead)> = Vec::new();
    let (initial, mut missing, kafka_offsets) = match mode {
        ReadMode::Initial(offsets) => (
            true,
            Vec::new(),
            key == 2 && offsets == ListOffsetsMode::Kafka,
        ),
        ReadMode::Retry(missing) | ReadMode::InPlace(missing) => (false, missing, false),
    };
    let duplicates = if kafka_offsets {
        Some(canonical_offsets(&mut request.topics, &active)?)
    } else {
        None
    };
    let fixed = fixed_size(&request, key, version)?;
    let mut out = Writer::new(fixed, common.max_response_bytes, store.take_response_buf())?;
    let invalid = request.replica != -1
        || request.isolation > 1
        || request.wait < 0
        || request.minimum < 0
        || request.maximum < 0;
    let maximum = usize::try_from(request.maximum)
        .unwrap_or(0)
        .min(common.max_response_bytes - fixed);
    let minimum = usize::try_from(request.minimum).unwrap_or(0).min(maximum);
    let mut record_bytes = 0usize;
    let mut budget = Budget {
        bytes: limits.scan_bytes,
        entries: limits.scan_entries,
    };
    // Timestamp scans reuse one payload buffer across requests. Fetch reads
    // into the response and leaves this buffer untouched.
    let mut scan_buf = store.take_scan_buf();
    out.i32(header.correlation_id)?;
    if key == 1 || version >= 2 {
        out.i32(0)?;
    }
    out.count(request.topics.len())?;
    // A Java consumer can request alpha/0, bravo/0, alpha/1 in that order.
    // Give blocks of the same name a shared slot, without regrouping the
    // request and changing which partition gets the remaining Fetch bytes.
    let unique_topics = kafka_offsets || request.topics.len() <= 1;
    let scan_names = !unique_topics && request.topics.len() <= 16;
    let mut topic_slots = HashMap::new();
    let mut short_slots = [None; 16];
    let mut split = false;
    let mut immediate = invalid;
    let mut live = false;
    let mut ordinal = 0;
    if scan_names {
        for (index, topic) in request.topics.iter().enumerate() {
            if let Some(first) = request
                .topics
                .iter()
                .take(index)
                .position(|t| t.name == topic.name)
            {
                short_slots[first] = Some(first);
                short_slots[index] = Some(first);
                split = true;
            }
        }
    } else if !unique_topics {
        topic_slots
            .try_reserve(request.topics.len())
            .map_err(|_| Error::Allocation)?;
        for (index, topic) in request.topics.iter().enumerate() {
            topic_slots
                .entry(topic.name)
                .and_modify(|slot| {
                    *slot = Some(index);
                    split = true;
                })
                .or_insert(None);
        }
    }
    let split_slot = |index: usize, name: &str| {
        if !split {
            None
        } else if scan_names {
            short_slots[index]
        } else {
            topic_slots.get(name).copied().flatten()
        }
    };
    // Only split Fetch topics need a cross-block index. Hash small numeric
    // keys once per partition, leaving ordinary requests on their inline path.
    let mut split_keys = HashMap::new();
    if key == 1 && split {
        for (index, topic) in request.topics.iter().enumerate() {
            let Some(slot) = split_slot(index, topic.name) else {
                continue;
            };
            active()?;
            split_keys
                .try_reserve(topic.parts.len())
                .map_err(|_| Error::Allocation)?;
            for part in &topic.parts {
                split_keys
                    .entry((slot, part.index))
                    .and_modify(|duplicate| *duplicate = true)
                    .or_insert(false);
            }
        }
    }
    for (topic_index, topic) in request.topics.iter().enumerate() {
        out.string(topic.name)?;
        out.count(topic.parts.len())?;
        let slot = split_slot(topic_index, topic.name);
        // Legacy ListOffsets rejects repeated names. Kafka mode already
        // folded its fragments before sizing the response.
        let sole_topic = key == 1 || slot.is_none();
        let named = if invalid || !sole_topic {
            None
        } else {
            catalog.by_name(topic.name)
        };
        let local_parts = key == 1 && slot.is_none();
        let short_parts = local_parts && topic.parts.len() <= 16;
        let increasing = short_parts && parts_increase(&topic.parts);
        let repeated_flags = if short_parts && !increasing {
            short_repeated_partitions(&topic.parts)
        } else {
            [false; 16]
        };
        let repeated_partitions = if !local_parts || short_parts {
            HashSet::new()
        } else {
            repeated_partition_indexes(&topic.parts)
        };
        for (part_index, part) in topic.parts.iter().enumerate() {
            active()?;
            let repeated = if key == 2 {
                duplicates
                    .as_ref()
                    .is_some_and(|keys| keys.contains(&(topic_index, part.index)))
            } else if let Some(slot) = slot {
                split_keys.get(&(slot, part.index)) == Some(&true)
            } else if increasing {
                false
            } else if short_parts {
                repeated_flags.get(part_index).copied().unwrap_or(true)
            } else {
                repeated_partitions.contains(&part.index)
            };
            let slot = ordinal;
            ordinal += 1;
            if missing.get(slot) == Some(&true) {
                out.fetch_error(version, part.index, 3)?;
                continue;
            }
            let target = selected(named, part, repeated, sole_topic, invalid, kafka_offsets);
            // KafkaApis excludes unknown keys before ReplicaManager decides
            // whether to wait. Losing a live key on a retry is a read error.
            if initial && key == 1 && matches!(target, Err(3)) {
                if minimum > 0 && request.wait > 0 && request.partition_count > 1 {
                    if missing.is_empty() {
                        missing = reserved(request.partition_count)?;
                        missing.resize(request.partition_count, false);
                    }
                    *missing.get_mut(slot).ok_or(Error::RequestCount)? = true;
                }
                out.fetch_error(version, part.index, 3)?;
                continue;
            }
            live = true;
            let (id, position, log_start, watermark, error) = match target {
                Err(error) => (None, None, -1, -1, error),
                Ok(target) => match store.open_bounds(target.id(), part.index) {
                    Ok((position, log_start, watermark)) => {
                        (Some(target.id()), position, log_start, watermark, 0)
                    }
                    Err(error) => (None, None, -1, -1, error),
                },
            };
            let mut error = stored_log_error(error, log_start, watermark);
            if key == 2 {
                let mut timestamp = -1;
                let mut offset = -1;
                // This profile serves ListOffsets v1-v3. Negative selectors
                // other than earliest/latest require a newer request version.
                if !kafka_offsets && error == 0 && part.offset < -2 {
                    error = 35;
                }
                if error == 0 {
                    // -1 latest, -2 earliest, -4 earliest local. -5 is the
                    // tiered end, which this log does not have. -3 is the
                    // maximum timestamp. Every other value, including a time
                    // before the epoch, is a timestamp search.
                    let query = list_query(part.offset);
                    if query == ListQuery::Earliest {
                        offset = log_start;
                    } else if query == ListQuery::Latest {
                        offset = watermark;
                    } else if query != ListQuery::TieredEnd && id.is_some() {
                        let want_max = query == ListQuery::MaxTimestamp;
                        let mut best = None;
                        let mut cursor = if want_max {
                            log_start
                        } else {
                            match store.timestamp_start(position, part.offset) {
                                Ok(offset) => offset.max(log_start),
                                Err(_) => {
                                    error = 56;
                                    watermark
                                }
                            }
                        };
                        'scan: while cursor < watermark {
                            active()?;
                            scan_buf.clear();
                            let loaded = match budget.read_into(
                                store,
                                position,
                                cursor,
                                &mut scan_buf,
                                None,
                                &active,
                            )? {
                                Err(code) => {
                                    error = code;
                                    break;
                                }
                                Ok(Some(view)) => view,
                                Ok(None) => {
                                    error = 56;
                                    break;
                                }
                            };
                            let payload = scan_buf.get(..loaded.len).ok_or(Error::StoredRecords)?;
                            let (checked, next) =
                                stored_records(payload, loaded.first_offset, loaded.record_count)?;
                            for batch in checked.batches() {
                                active()?;
                                let batch = batch.map_err(|_| Error::StoredRecords)?;
                                if want_max {
                                    if let Some(found) =
                                        observe_max(batch, log_start, watermark, &active)?
                                    {
                                        best = Some(match best {
                                            Some(current) if found <= current => current,
                                            _ => found,
                                        });
                                    }
                                } else if let Some(found) = first_timestamp(
                                    batch,
                                    part.offset,
                                    log_start,
                                    watermark,
                                    &active,
                                )? {
                                    (timestamp, offset) = found;
                                    break 'scan;
                                }
                            }
                            if next <= cursor {
                                return Err(Error::StoredRecords);
                            }
                            cursor = next;
                        }
                        if want_max && error == 0 {
                            if let Some((found_timestamp, found_offset)) = best {
                                timestamp = found_timestamp;
                                offset = found_offset;
                            }
                        }
                    }
                }
                out.i32(part.index)?;
                out.i16(error)?;
                out.i64(timestamp)?;
                out.i64(offset)?;
                continue;
            }
            if error == 0 && (part.offset < log_start || part.offset > watermark) {
                error = 1;
            }
            if error == 0 && part.maximum < 0 {
                error = 42;
            }
            if error != 0 {
                immediate = true;
                out.fetch_error(version, part.index, error)?;
                continue;
            }
            let part_start = out.bytes.len();
            out.i32(part.index)?;
            out.i16(0)?;
            out.i64(watermark)?;
            out.i64(watermark)?;
            if version >= 5 {
                out.i64(log_start)?;
            }
            out.i32(if request.isolation == 1 { 0 } else { -1 })?;
            let length_at = out.bytes.len();
            out.i32(0)?;
            let data_at = out.bytes.len();
            let part_reads = reads.len();
            let mut planned_bytes = 0usize;
            if part.offset < watermark {
                let mut cursor = part.offset;
                let part_maximum =
                    usize::try_from(part.maximum).map_err(|_| Error::StoredRecords)?;
                let mut part_bytes = 0usize;
                // A window belongs to this partition and this snapshot only.
                let mut window = journal::FetchWindow::default();
                'read: while cursor < watermark {
                    active()?;
                    if record_bytes != 0 && (record_bytes >= maximum || part_bytes >= part_maximum)
                    {
                        break;
                    }
                    let start = cursor;
                    let payload_at = out.bytes.len();
                    let available = maximum
                        .saturating_sub(record_bytes)
                        .min(part_maximum.saturating_sub(part_bytes))
                        .min(
                            common
                                .max_response_bytes
                                .saturating_sub(fixed)
                                .saturating_sub(record_bytes),
                        );
                    let plan = if in_place {
                        None
                    } else {
                        let available = available.min(budget.bytes);
                        store.plan_read(position, cursor, watermark, available, budget.entries)
                    };
                    if let Some(read) = plan {
                        budget.bytes -= read.bytes;
                        budget.entries -= read.entry_count();
                        record_bytes += read.bytes;
                        planned_bytes += read.bytes;
                        reads.try_reserve(1).map_err(|_| Error::Allocation)?;
                        reads.push((payload_at, read));
                        // The next entry did not fit. Leave it for the next
                        // Fetch instead of reading it to return part of it.
                        break;
                    }
                    let loaded = match budget.read_into(
                        store,
                        position,
                        cursor,
                        &mut out.bytes,
                        Some((&mut window, available, watermark)),
                        &active,
                    )? {
                        Err(code) => {
                            error = code;
                            break;
                        }
                        Ok(Some(view)) => view,
                        Ok(None) => {
                            error = 56;
                            break;
                        }
                    };
                    let payload_end = out.bytes.len();
                    let mut keep_from = None;
                    let mut keep_to = payload_at;
                    let mut stop = false;
                    let entry_next;
                    let mut failed = None;
                    {
                        let payload = out
                            .bytes
                            .get(payload_at..payload_end)
                            .ok_or(Error::StoredRecords)?;
                        let (checked, next) =
                            stored_records(payload, loaded.first_offset, loaded.record_count)?;
                        entry_next = next;
                        // Storage checked the range of every batch. With both ends
                        // visible and all bytes inside the page, keep the whole span.
                        if checked.first_offset() == Some(cursor)
                            && entry_next <= watermark
                            && payload.len() <= available
                        {
                            active()?;
                            part_bytes += payload.len();
                            record_bytes += payload.len();
                            cursor = entry_next;
                            continue;
                        }
                        let mut at = 0usize;
                        for batch in checked.batches() {
                            active()?;
                            let batch = match batch {
                                Ok(batch) => batch,
                                Err(_) => {
                                    failed = Some(Error::StoredRecords);
                                    break;
                                }
                            };
                            let end = match at.checked_add(batch.bytes.len()) {
                                Some(end) => end,
                                None => {
                                    failed = Some(Error::StoredRecords);
                                    break;
                                }
                            };
                            if batch.next_offset <= cursor {
                                at = end;
                                continue;
                            }
                            if batch_crosses_watermark(
                                batch.base_offset,
                                batch.next_offset,
                                watermark,
                            ) {
                                stop = true;
                                break;
                            }
                            let next_part = match part_bytes.checked_add(batch.bytes.len()) {
                                Some(next_part) => next_part,
                                None => {
                                    failed = Some(Error::ResponseLimit);
                                    break;
                                }
                            };
                            let next_total = match record_bytes.checked_add(batch.bytes.len()) {
                                Some(next_total) => next_total,
                                None => {
                                    failed = Some(Error::ResponseLimit);
                                    break;
                                }
                            };
                            if record_bytes != 0
                                && (next_part > part_maximum || next_total > maximum)
                            {
                                stop = true;
                                break;
                            }
                            if fixed
                                .checked_add(next_total)
                                .is_none_or(|n| n > common.max_response_bytes)
                            {
                                failed = Some(Error::ResponseLimit);
                                break;
                            }
                            if keep_from.is_none() {
                                keep_from = Some(payload_at.saturating_add(at));
                            }
                            keep_to = payload_at.saturating_add(end);
                            part_bytes = next_part;
                            record_bytes = next_total;
                            cursor = batch.next_offset;
                            at = end;
                        }
                    }
                    match keep_from {
                        Some(from) => {
                            if from != payload_at {
                                out.bytes.copy_within(from..keep_to, payload_at);
                            }
                            out.bytes
                                .truncate(payload_at.saturating_add(keep_to.saturating_sub(from)));
                        }
                        None => out.bytes.truncate(payload_at),
                    }
                    if let Some(error) = failed {
                        return Err(error);
                    }
                    if stop {
                        break 'read;
                    }
                    if cursor < watermark {
                        if entry_next <= start {
                            return Err(Error::StoredRecords);
                        }
                        cursor = entry_next;
                    }
                }
            }
            if error != 0 {
                immediate = true;
                let removed = out.bytes.len().saturating_sub(data_at) + planned_bytes;
                reads.truncate(part_reads);
                record_bytes = record_bytes.saturating_sub(removed);
                out.bytes.truncate(part_start);
                out.fetch_error(version, part.index, error)?;
            } else if out.bytes.len() + planned_bytes != data_at {
                out.patch_length(length_at, out.bytes.len() + planned_bytes - data_at)?;
            }
        }
    }
    active()?;
    store.keep_scan_buf(scan_buf);
    Ok(Snapshot {
        response: out.bytes,
        reads,
        record_bytes,
        minimum_bytes: minimum,
        wait: Duration::from_millis(u64::from(
            u32::try_from(request.wait).unwrap_or(0).min(limits.wait_ms),
        )),
        immediate: immediate || key == 2 || !live,
        missing,
    })
}

#[cfg(test)]
mod tests {
    use super::list_query;
    use super::ListQuery;

    fn part(index: i32) -> super::Part {
        super::Part {
            index,
            offset: 0,
            maximum: 0,
        }
    }

    #[test]
    fn a_header_after_records_does_not_double_the_buffer() {
        let mut writer = super::Writer::new(64, 1024 * 1024, Vec::new())
            .unwrap_or_else(|error| panic!("{error:?}"));
        let payload = vec![1u8; 4096];
        writer
            .bytes(&payload)
            .unwrap_or_else(|error| panic!("{error:?}"));
        let grown = writer.bytes.capacity();
        writer.i32(7).unwrap_or_else(|error| panic!("{error:?}"));
        assert!(writer.bytes.capacity() >= writer.bytes.len());
        assert!(writer.bytes.capacity() < grown.saturating_mul(2));
        assert_eq!(
            writer.bytes.get(writer.bytes.len() - 4..),
            Some(&[0, 0, 0, 7][..])
        );
    }

    #[test]
    fn a_single_fetch_slot_stays_inline() {
        let mut parts = super::exact_list(1).unwrap_or_else(|error| panic!("{error:?}"));
        assert!(matches!(parts, super::List::Empty));
        parts.push(part(0));
        assert!(matches!(parts, super::List::One(_)));
        assert_eq!(parts.len(), 1);
        assert_eq!(parts.first().map(|part| part.index), Some(0));
        let mut many = super::exact_list(2).unwrap_or_else(|error| panic!("{error:?}"));
        assert!(matches!(many, super::List::Many(_)));
        many.push(part(0));
        many.push(part(1));
        assert_eq!(many.len(), 2);
        assert!(matches!(many, super::List::Many(_)));
    }

    #[test]
    fn repeated_partitions_are_only_tracked_when_the_list_is_not_increasing() {
        assert!(super::repeated_partition_indexes(&[part(0), part(1), part(4)]).is_empty());
        assert!(super::repeated_partition_indexes(&[part(2), part(0), part(1)]).is_empty());
        assert!(super::repeated_partition_indexes(&[part(3)]).is_empty());
        let adjacent = super::repeated_partition_indexes(&[part(1), part(1)]);
        assert!(adjacent.contains(&1));
        let later = super::repeated_partition_indexes(&[part(1), part(0), part(1)]);
        assert!(later.contains(&1));
        assert!(!later.contains(&0));
        assert!(!super::index_repeats(&[part(1), part(0)], 1));
        assert!(super::index_repeats(&[part(1), part(0), part(1)], 1));
        assert!(!super::index_repeats(&[part(1), part(0), part(1)], 0));
        let flags = super::short_repeated_partitions(&[part(1), part(0), part(1)]);
        assert_eq!(
            (
                flags.first().copied(),
                flags.get(1).copied(),
                flags.get(2).copied()
            ),
            (Some(true), Some(false), Some(true))
        );
        assert!(super::parts_increase(&[part(0), part(2)]));
        assert!(!super::parts_increase(&[part(2), part(0)]));
    }

    #[test]
    fn a_short_topic_list_finds_a_repeated_name_without_a_count_map() {
        assert!(!super::name_repeats(["orders", "payments"], "orders"));
        assert!(super::name_repeats(
            ["orders", "payments", "orders"],
            "orders"
        ));
        assert!(!super::name_repeats(
            ["orders", "payments", "orders"],
            "payments"
        ));
        assert!(!super::name_repeats(["orders"], "orders"));
    }

    #[test]
    fn response_bytes_keep_earlier_fields_as_the_buffer_grows() {
        let mut writer = super::Writer::new(4, 10_000, Vec::new()).unwrap();
        writer.i32(1).unwrap();
        for value in 2..40 {
            writer.i32(value).unwrap();
        }
        assert_eq!(writer.bytes.len(), 39 * 4);
        assert_eq!(&writer.bytes[..4], &1i32.to_be_bytes());
        assert_eq!(&writer.bytes[38 * 4..], &39i32.to_be_bytes());
    }

    #[test]
    fn partial_response_buffer_is_reserved_before_encoding() {
        const PLANNED: usize = 192;
        let expected: Vec<u8> = (0_i32..48).flat_map(i32::to_be_bytes).collect();
        for initial in [0, 1, 64, 128, 191, 192, 256] {
            let mut spare = Vec::with_capacity(initial);
            spare.resize(initial.min(17), 0xa5);
            let mut writer = super::Writer::new(PLANNED, PLANNED, spare).unwrap();
            assert!(writer.bytes.is_empty());
            assert!(
                writer.bytes.capacity() >= PLANNED,
                "initial capacity {initial}"
            );
            let capacity = writer.bytes.capacity();
            let pointer = writer.bytes.as_ptr();
            for value in 0_i32..48 {
                writer.i32(value).unwrap();
            }
            assert_eq!(writer.bytes, expected);
            assert_eq!(writer.bytes.capacity(), capacity);
            assert_eq!(writer.bytes.as_ptr(), pointer);
            assert!(matches!(
                writer.bytes(&[0]),
                Err(super::Error::ResponseLimit)
            ));
            let mut warm = super::Writer::new(PLANNED, PLANNED, writer.bytes).unwrap();
            warm.bytes(&expected).unwrap();
            assert_eq!(warm.bytes, expected);
            assert_eq!(warm.bytes.capacity(), capacity);
            assert_eq!(warm.bytes.as_ptr(), pointer);
        }
    }

    #[test]
    fn partially_spare_fetch_buffer_reserves_the_entire_next_field() {
        for maximum in [500, 1000] {
            let mut writer = super::Writer::new(0, maximum, Vec::with_capacity(400)).unwrap();
            writer.bytes(&[0x11; 100]).unwrap();
            writer.reserve_bytes(400).unwrap();
            assert!(writer.bytes.capacity() - writer.bytes.len() >= 400);
            let capacity = writer.bytes.capacity();
            let pointer = writer.bytes.as_ptr();
            writer.bytes(&[0x22; 400]).unwrap();
            assert_eq!(&writer.bytes[..100], &[0x11; 100]);
            assert_eq!(&writer.bytes[100..], &[0x22; 400]);
            assert_eq!(writer.bytes.capacity(), capacity);
            assert_eq!(writer.bytes.as_ptr(), pointer);
            let expected = writer.bytes.clone();
            let mut warm = super::Writer::new(0, maximum, writer.bytes).unwrap();
            warm.bytes(&expected).unwrap();
            assert_eq!(warm.bytes, expected);
            assert_eq!(warm.bytes.capacity(), capacity);
            assert_eq!(warm.bytes.as_ptr(), pointer);
            let before = warm.bytes.clone();
            assert!(matches!(
                warm.reserve_bytes(maximum - expected.len() + 1),
                Err(super::Error::ResponseLimit)
            ));
            assert_eq!(warm.bytes, before);
            assert_eq!(warm.bytes.capacity(), capacity);
        }
    }

    #[test]
    fn a_batch_that_crosses_the_high_watermark_is_not_fetched() {
        assert!(!super::batch_crosses_watermark(0, 2, 2));
        assert!(super::batch_crosses_watermark(0, 3, 2));
        assert!(super::batch_crosses_watermark(2, 4, 2));
        assert!(!super::batch_crosses_watermark(0, 1, 2));
    }

    #[test]
    fn a_listed_offset_must_fall_inside_the_log() {
        assert!(super::offset_in_log(1, 1, 4));
        assert!(super::offset_in_log(3, 1, 4));
        assert!(!super::offset_in_log(0, 1, 4));
        assert!(!super::offset_in_log(4, 1, 4));
        assert!(!super::offset_in_log(1, 2, 2));
    }

    #[test]
    fn a_log_start_past_the_high_watermark_is_storage_corruption() {
        assert_eq!(super::stored_log_error(0, 5, 2), 56);
        assert_eq!(super::stored_log_error(0, 2, 2), 0);
        assert_eq!(super::stored_log_error(0, 1, 4), 0);
        assert_eq!(super::stored_log_error(3, 5, 2), 3);
    }

    #[test]
    fn failed_fetch_uses_unknown_log_boundaries() {
        for (version, size, storage) in [(4, 30, 6), (5, 38, 6), (6, 38, 56)] {
            for (code, wire) in [(1, 1), (3, 3), (super::stored_log_error(0, 5, 2), storage)] {
                let mut writer = super::Writer::new(size, size, Vec::new()).unwrap();
                writer.fetch_error(version, 2, code).unwrap();
                assert_eq!(writer.bytes.len(), size);
                assert_eq!(&writer.bytes[..6], &[0, 0, 0, 2, 0, wire]);
                assert!(writer.bytes[6..size - 8].iter().all(|b| *b == 255));
                assert_eq!(&writer.bytes[size - 8..], &[0; 8]);
            }
        }
    }

    #[test]
    fn a_tied_max_timestamp_keeps_the_earlier_offset() {
        assert_eq!(super::earlier_max_offset(None, 5, 3), (5, 3));
        assert_eq!(super::earlier_max_offset(Some((5, 1)), 5, 3), (5, 1));
        assert_eq!(super::earlier_max_offset(Some((5, 4)), 5, 2), (5, 2));
        assert_eq!(super::earlier_max_offset(Some((4, 1)), 9, 2), (9, 2));
        assert_eq!(super::earlier_max_offset(Some((9, 4)), 4, 1), (9, 4));
    }

    #[test]
    fn a_pre_epoch_timestamp_is_searched() {
        assert_eq!(list_query(-1), ListQuery::Latest);
        assert_eq!(list_query(-2), ListQuery::Earliest);
        assert_eq!(list_query(-4), ListQuery::Earliest);
        assert_eq!(list_query(-3), ListQuery::MaxTimestamp);
        assert_eq!(list_query(-5), ListQuery::TieredEnd);
        assert_eq!(list_query(-100), ListQuery::Timestamp(-100));
        assert_eq!(list_query(0), ListQuery::Timestamp(0));
    }
}
