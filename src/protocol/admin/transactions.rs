//! Transaction codecs: DescribeTransactions and ListTransactions.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;

/// One topic in a DescribeTransactions v0 transaction state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<i32>,
}

impl TransactionTopic {
    /// Topic name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Partition indexes in this transaction.
    #[must_use]
    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }
}

/// One transactional.id result from DescribeTransactions (api 65) v0.
///
/// Java `TransactionDescription` (without `coordinatorId`, which Java
/// fills from the hop node). [`Self::transaction_start_time_ms`] is
/// `None` when the wire value is negative (Java `OptionalLong`).
/// [`Self::error`] / [`Self::error_results`] are Java
/// `DescribeTransactionsRequest.getErrorResponse` (one transactional.id /
/// the `TransactionStates` list).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionState {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Kafka `transactional.id`.
    pub transactional_id: String,
    /// Transaction state name from the broker.
    pub transaction_state: String,
    /// Transaction timeout in milliseconds.
    pub transaction_timeout_ms: i32,
    /// Transaction start time in milliseconds since the Unix epoch.
    pub transaction_start_time_ms: i64,
    /// Producer id, or `-1`.
    pub producer_id: i64,
    /// Producer epoch, or `-1`.
    pub producer_epoch: i16,
    /// Topics in this request or response.
    pub topics: Vec<TransactionTopic>,
}

impl TransactionState {
    /// Java `DescribeTransactionsRequest.getErrorResponse` one
    /// transactional.id.
    ///
    /// Sets `TransactionalId` and `ErrorCode`. Other fields are JSON
    /// defaults: empty `TransactionState`, `TransactionTimeoutMs` `0`,
    /// `TransactionStartTimeMs` `0`, `ProducerId` `0`, `ProducerEpoch`
    /// `0`, empty `Topics`. Throttle is the JSON default (`0`) from
    /// convenience encode; official Java also sets `throttleTimeMs` from
    /// the argument. [`encode_describe_transactions_response`] still
    /// writes `0`.
    #[must_use]
    pub fn error(transactional_id: impl Into<String>, error_code: i16) -> Self {
        Self {
            error_code,
            transactional_id: transactional_id.into(),
            transaction_state: String::new(),
            transaction_timeout_ms: 0,
            transaction_start_time_ms: 0,
            producer_id: 0,
            producer_epoch: 0,
            topics: Vec::new(),
        }
    }

    /// Java `DescribeTransactionsRequest.getErrorResponse`
    /// `TransactionStates`.
    ///
    /// Maps each request transactional.id through [`Self::error`].
    #[must_use]
    pub fn error_results<I>(transactional_ids: I, error_code: i16) -> Vec<Self>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        transactional_ids
            .into_iter()
            .map(|id| Self::error(id, error_code))
            .collect()
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Kafka `transactional.id`.
    #[must_use]
    pub fn transactional_id(&self) -> &str {
        self.transactional_id.as_str()
    }

    /// Java `TransactionDescription.state` as the broker string.
    ///
    /// This is not a parsed Java `TransactionState` enum (`TransactionState`
    /// is this describe result).
    #[must_use]
    pub fn state(&self) -> &str {
        self.transaction_state.as_str()
    }

    /// Java `TransactionDescription.producerId`.
    #[must_use]
    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    /// Java `TransactionDescription.producerEpoch`.
    #[must_use]
    pub fn producer_epoch(&self) -> i16 {
        self.producer_epoch
    }

    /// Java `TransactionDescription.transactionTimeoutMs`.
    #[must_use]
    pub fn transaction_timeout_ms(&self) -> i32 {
        self.transaction_timeout_ms
    }

    /// Java `TransactionDescription.transactionStartTimeMs` (`None` when the wire value is negative).
    #[must_use]
    pub fn transaction_start_time_ms(&self) -> Option<i64> {
        (self.transaction_start_time_ms >= 0).then_some(self.transaction_start_time_ms)
    }

    /// Topics and partitions in this transaction.
    #[must_use]
    pub fn topics(&self) -> &[TransactionTopic] {
        &self.topics
    }
}

/// Java `DescribeTransactionsResponse` helpers.
pub struct DescribeTransactionsResponse;

impl DescribeTransactionsResponse {
    /// Java `DescribeTransactionsResponse.errorCounts`.
    ///
    /// Counts per-transactional-id error codes (including `NONE`). There
    /// is no top-level `errorCode`.
    #[must_use]
    pub fn error_counts(states: &[TransactionState]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for state in states {
            let count = counts.entry(state.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// DescribeTransactions v0 (flexible from v0; KIP-664).
///
/// Official Apache JSON (`apiKey: 65`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`) and kafka-protocol 0.18.0: this crate
/// targets v0, the only version a client encodes (`VERSIONS` min=max=0).
/// v0 is flexible. Request: compact `TransactionalIds` `[]string`,
/// tagged. No timeout field. Response: `ThrottleTimeMs` INT32, compact
/// `TransactionStates` of `{ErrorCode INT16, TransactionalId compact,
/// TransactionState compact, TransactionTimeoutMs INT32,
/// TransactionStartTimeMs INT64, ProducerId INT64, ProducerEpoch INT16,
/// Topics compact [{Topic compact, Partitions compact []INT32, tagged}],
/// tagged}`, tagged. There is no top-level `error_code` — 16 is the
/// first result ErrorCode, after throttle and the compact states length
/// (bytes 5–6 for a one-result fixture). Fixture transactional ids only.
pub fn encode_describe_transactions_request(
    buf: &mut BytesMut,
    transactional_ids: &[String],
) -> crate::error::Result<()> {
    encode_describe_transactions_ids(buf, transactional_ids)
}

/// Encode DescribeTransactions from caller ids.
pub(crate) fn encode_describe_transactions_ids<T: AsRef<str>>(
    buf: &mut BytesMut,
    transactional_ids: &[T],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(transactional_ids.len()))?;
    for id in transactional_ids {
        buf::put_compact_string(buf, Some(id.as_ref()))?;
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeTransactions request.
pub fn decode_describe_transactions_request<B: Buf>(buf: &mut B) -> Result<Vec<String>> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut ids = Vec::with_capacity(n);
    for _ in 0..n {
        ids.push(buf::get_compact_string(buf)?.unwrap_or_default());
    }
    buf::skip_tagged_fields(buf)?;
    Ok(ids)
}

/// Encode a DescribeTransactions response.
///
/// ThrottleTimeMs is the JSON default (`0`) on spoken v0 (JSON `0+`).
pub fn encode_describe_transactions_response(
    buf: &mut BytesMut,
    states: &[TransactionState],
) -> crate::error::Result<()> {
    encode_describe_transactions_response_with_throttle(buf, states, 0)
}

/// Encode DescribeTransactions v0 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on spoken v0. Kafka 4.0
/// `validVersions` is `"0"`. This crate speaks 0. v1+ is not spoken.
/// There is no top-level ErrorCode.
pub fn encode_describe_transactions_response_with_throttle(
    buf: &mut BytesMut,
    states: &[TransactionState],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, true, Some(states.len()))?;
    for s in states {
        buf.put_i16(s.error_code);
        buf::put_compact_string(buf, Some(&s.transactional_id))?;
        buf::put_compact_string(buf, Some(&s.transaction_state))?;
        buf.put_i32(s.transaction_timeout_ms);
        buf.put_i64(s.transaction_start_time_ms);
        buf.put_i64(s.producer_id);
        buf.put_i16(s.producer_epoch);
        buf::put_array_len(buf, true, Some(s.topics.len()))?;
        for t in &s.topics {
            buf::put_compact_string(buf, Some(&t.name))?;
            buf::put_array_len(buf, true, Some(t.partitions.len()))?;
            for p in &t.partitions {
                buf.put_i32(*p);
            }
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeTransactions response.
///
/// Returns `(states, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). There is no top-level ErrorCode.
pub fn decode_describe_transactions_response<B: Buf>(
    buf: &mut B,
) -> Result<(Vec<TransactionState>, i32)> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut states = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let transactional_id = buf::get_compact_string(buf)?.unwrap_or_default();
        let transaction_state = buf::get_compact_string(buf)?.unwrap_or_default();
        let transaction_timeout_ms = buf::get_i32(buf)?;
        let transaction_start_time_ms = buf::get_i64(buf)?;
        let producer_id = buf::get_i64(buf)?;
        let producer_epoch = buf::get_i16(buf)?;
        let tn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let name = buf::get_compact_string(buf)?.unwrap_or_default();
            let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                partitions.push(buf::get_i32(buf)?);
            }
            buf::skip_tagged_fields(buf)?;
            topics.push(TransactionTopic { name, partitions });
        }
        buf::skip_tagged_fields(buf)?;
        states.push(TransactionState {
            error_code,
            transactional_id,
            transaction_state,
            transaction_timeout_ms,
            transaction_start_time_ms,
            producer_id,
            producer_epoch,
            topics,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok((states, throttle_time_ms))
}

/// `true` when ListTransactions `version` is flexible (all spoken versions).
///
/// v0 is StateFilters / ProducerIdFilters plus tagged fields. v1 adds
/// DurationFilter INT64 (KIP-994; negative means no duration filter). Kafka
/// v2 adds nullable TransactionalIdPattern. All versions are flexible.
fn list_transactions_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(true),
        other => Err(Error::protocol(format!(
            "ListTransactions version {other} is not implemented"
        ))),
    }
}

/// One transactional.id listing from ListTransactions (api 66) v0–v2.
///
/// Java `TransactionListing`. This is not [`TransactionState`]
/// (DescribeTransactions api 65).
///
/// [`std::fmt::Display`] is Java `TransactionListing.toString`. The state is the
/// broker string, not a crate enum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionListing {
    /// Kafka `transactional.id`.
    pub transactional_id: String,
    /// Producer id, or `-1`.
    pub producer_id: i64,
    /// Transaction state name from the broker.
    pub transaction_state: String,
}

impl TransactionListing {
    /// Java `TransactionListing.transactionalId`.
    #[must_use]
    pub fn transactional_id(&self) -> &str {
        self.transactional_id.as_str()
    }

    /// Java `TransactionListing.producerId`.
    #[must_use]
    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    /// Java `TransactionListing.state` as the broker string.
    #[must_use]
    pub fn state(&self) -> &str {
        self.transaction_state.as_str()
    }
}

impl fmt::Display for TransactionListing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TransactionListing(transactionalId='")?;
        f.write_str(self.transactional_id())?;
        f.write_str("', producerId=")?;
        write!(f, "{}", self.producer_id())?;
        f.write_str(", transactionState=")?;
        f.write_str(self.state())?;
        f.write_str(")")
    }
}

/// ListTransactions v0–v2 body (api 66).
///
/// Official Apache JSON (`apiKey: 66`, `validVersions: "0-1"`,
/// `flexibleVersions: "0+"`). This crate speaks 0–2. v1 is DurationFilter
/// (KIP-994); v2 adds TransactionalIdPattern. v0–v2 are flexible.
/// Request: compact `StateFilters` `[]string`, compact
/// `ProducerIdFilters` `[]INT64`, `DurationFilter` INT64 on v1, tagged.
/// Response: `ThrottleTimeMs` INT32, top-level `ErrorCode` INT16,
/// compact `UnknownStateFilters` `[]string`, compact
/// `TransactionStates` of `{TransactionalId compact, ProducerId INT64,
/// TransactionState compact, tagged}`, tagged. v1 response matches v0.
/// Measured: **16 is the top-level ErrorCode at bytes 4–5**, after
/// throttle. Not a first-result field (DescribeTransactions puts 16
/// at bytes 5–6). Fixture transactional ids only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListTransactionsResponse {
    /// ListTransactions `ThrottleTimeMs` (JSON `0+`). First field.
    /// JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Transaction state filters the broker did not recognize.
    pub unknown_state_filters: Vec<String>,
    /// Matching transactions.
    pub transaction_states: Vec<TransactionListing>,
}

impl ListTransactionsResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        unknown_state_filters: Vec<String>,
        transaction_states: Vec<TransactionListing>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            unknown_state_filters,
            transaction_states,
        }
    }

    /// ListTransactions `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Transaction state filters the broker did not recognize.
    #[must_use]
    pub fn unknown_state_filters(&self) -> &[String] {
        &self.unknown_state_filters
    }

    /// Matching transactions.
    #[must_use]
    pub fn transaction_states(&self) -> &[TransactionListing] {
        &self.transaction_states
    }

    /// Java `ListTransactionsResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `updateErrorCounts` / `AbstractResponse.errorCounts`). Unknown
    /// state filters and listings are not counted. This is not
    /// DescribeTransactions `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }
}

/// Java `ListTransactionsRequest` helpers.
pub struct ListTransactionsRequest;

/// Typed API66 request fields, including the nullable v2 transaction-ID pattern.
///
/// Raw non-null patterns, including an empty string, require v2. Public Admin
/// options normalize an empty pattern to no filter. Patterns are interpreted by
/// the broker; the client does not compile or evaluate regular expressions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListTransactionsRequestData {
    /// Broker transaction-state names; empty selects every state.
    pub state_filters: Vec<String>,
    /// Producer IDs; empty selects every ID.
    pub producer_id_filters: Vec<i64>,
    /// Minimum transaction duration; negative means unfiltered.
    pub duration_ms: i64,
    /// Nullable broker regular expression, available in v2.
    pub transactional_id_pattern: Option<String>,
}

impl Default for ListTransactionsRequestData {
    fn default() -> Self {
        Self {
            state_filters: Vec::new(),
            producer_id_filters: Vec::new(),
            duration_ms: -1,
            transactional_id_pattern: None,
        }
    }
}

impl ListTransactionsRequest {
    /// Java `ListTransactionsRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. UnknownStateFilters and
    /// TransactionStates stay empty. Request StateFilters /
    /// ProducerIdFilters / DurationFilter are not copied.
    /// ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`ListTransactionsResponse::new`] fills `0`). Official Java
    /// `getErrorResponse` sets `throttleTimeMs` from the argument. This
    /// is not [`ListTransactionsResponse::error_counts`] / DescribeCluster
    /// `getErrorResponse` / UnregisterBroker `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> ListTransactionsResponse {
        ListTransactionsResponse::new(error_code, Vec::new(), Vec::new())
    }

    /// Java `ListTransactionsRequest.Builder.build`.
    ///
    /// A non-negative DurationFilter on v0 is `UnsupportedVersionException`
    /// (Java `durationFilter() >= 0`). `-1` is allowed on v0. Encode still
    /// writes independently after this helper. This crate speaks 0–2.
    /// This is not [`Self::error_response`].
    pub fn build(version: i16, duration_ms: i64) -> Result<()> {
        Self::build_with_pattern(version, duration_ms, None)
    }

    /// Validate duration and raw nullable-pattern representability.
    pub fn build_with_pattern(version: i16, duration_ms: i64, pattern: Option<&str>) -> Result<()> {
        if !(0..=2).contains(&version) {
            return Err(Error::Unsupported(
                "ListTransactions supports versions0–2".into(),
            ));
        }
        if version < 1 && duration_ms >= 0 {
            return Err(Error::Unsupported(
                "Duration filter can be set only when using API version 1 or higher. If client is connected to an older broker, do not specify duration filter or set duration filter to -1.".into(),
            ));
        }
        if version < 2 && pattern.is_some() {
            return Err(Error::Unsupported(
                "TransactionalIdPattern requires ListTransactions v2".into(),
            ));
        }
        Ok(())
    }
}

/// Encode a ListTransactions v0–v2 request.
///
/// [`ListTransactionsRequest::build`] is Java
/// `ListTransactionsRequest.Builder.build` (rejects a non-negative
/// DurationFilter on v0). Encode still writes independently after that
/// helper.
pub fn encode_list_transactions_request(
    buf: &mut BytesMut,
    version: i16,
    state_filters: &[String],
    producer_id_filters: &[i64],
    duration_ms: i64,
) -> crate::error::Result<()> {
    encode_list_transactions_request_with_pattern(
        buf,
        version,
        state_filters,
        producer_id_filters,
        duration_ms,
        None,
    )
}

/// Encode a typed v0–v2 request. All option checks precede output writes.
pub fn encode_list_transactions_request_data(
    buf: &mut BytesMut,
    version: i16,
    request: &ListTransactionsRequestData,
) -> Result<()> {
    encode_list_transactions_request_with_pattern(
        buf,
        version,
        &request.state_filters,
        &request.producer_id_filters,
        request.duration_ms,
        request.transactional_id_pattern.as_deref(),
    )
}

/// Encode borrowed v0–v2 fields with a raw nullable pattern.
///
/// Filters have at most8,192 elements, state text and pattern at most256 KiB
/// each. A non-null pattern on v0/v1 is refused without changing `buf`.
pub fn encode_list_transactions_request_with_pattern(
    buf: &mut BytesMut,
    version: i16,
    state_filters: &[String],
    producer_id_filters: &[i64],
    duration_ms: i64,
    pattern: Option<&str>,
) -> Result<()> {
    encode_list_transactions_states(
        buf,
        version,
        state_filters,
        producer_id_filters,
        duration_ms,
        pattern,
    )
}

/// Encode ListTransactions from caller state-filter names.
pub(crate) fn encode_list_transactions_states<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    state_filters: &[T],
    producer_id_filters: &[i64],
    duration_ms: i64,
    pattern: Option<&str>,
) -> Result<()> {
    let _flexible = list_transactions_flexible(version)?;
    ListTransactionsRequest::build_with_pattern(version, duration_ms, pattern)?;
    let text_bytes = state_filters
        .iter()
        .try_fold(0usize, |sum, state| sum.checked_add(state.as_ref().len()));
    if state_filters.len() > 8_192
        || producer_id_filters.len() > 8_192
        || text_bytes.is_none_or(|n| n > 256 * 1024)
        || pattern.is_some_and(|p| p.len() > 256 * 1024)
    {
        return Err(Error::protocol(
            "ListTransactions request exceeds local filter limits",
        ));
    }
    buf::put_array_len(buf, true, Some(state_filters.len()))?;
    for state in state_filters {
        buf::put_compact_string(buf, Some(state.as_ref()))?;
    }
    buf::put_array_len(buf, true, Some(producer_id_filters.len()))?;
    for id in producer_id_filters {
        buf.put_i64(*id);
    }
    if version >= 1 {
        buf.put_i64(duration_ms);
    }
    if version >= 2 {
        buf::put_compact_string(buf, pattern)?;
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ListTransactions request: `(states, producer_ids, duration_ms)`.
///
/// `duration_ms` is `-1` on v0. This legacy tuple decoder accepts v0/v1;
/// use [`decode_list_transactions_request_data`] to retain the v2 pattern.
pub fn decode_list_transactions_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<String>, Vec<i64>, i64)> {
    if version >= 2 {
        return Err(Error::Unsupported(
            "use typed ListTransactions v2 decoder to retain TransactionalIdPattern".into(),
        ));
    }
    let request = decode_list_transactions_request_data(buf, version)?;
    Ok((
        request.state_filters,
        request.producer_id_filters,
        request.duration_ms,
    ))
}

fn list_transactions_bounded_string<B: Buf>(
    buf: &mut B,
    nullable: bool,
    limit: usize,
) -> Result<Option<String>> {
    let length = buf::get_unsigned_varint(buf)?;
    if length == 0 {
        return if nullable {
            Ok(None)
        } else {
            Err(Error::protocol("null ListTransactions state string"))
        };
    }
    let length = usize::try_from(length - 1)
        .map_err(|_| Error::protocol("ListTransactions string length overflow"))?;
    if length > limit {
        return Err(Error::protocol(
            "ListTransactions string exceeds local limit",
        ));
    }
    buf::need(buf, length)?;
    let bytes = buf.copy_to_bytes(length);
    let value = std::str::from_utf8(&bytes)
        .map_err(|_| Error::protocol("invalid ListTransactions UTF-8"))?;
    Ok(Some(value.to_owned()))
}

/// Decode bounded v0–v2 fields while retaining null versus empty raw patterns.
pub fn decode_list_transactions_request_data<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ListTransactionsRequestData> {
    let _flexible = list_transactions_flexible(version)?;
    let n = buf::get_array_len(buf, true)?
        .ok_or_else(|| Error::protocol("null ListTransactions state filters"))?;
    if n > 8_192 || n > buf.remaining() {
        return Err(Error::protocol(
            "ListTransactions state count exceeds local input limits",
        ));
    }
    let mut state_filters = Vec::with_capacity(n);
    let mut text_bytes = 0usize;
    for _ in 0..n {
        let value = list_transactions_bounded_string(buf, false, 256 * 1024 - text_bytes)?
            .ok_or_else(|| Error::protocol("null ListTransactions state filter"))?;
        text_bytes += value.len();
        state_filters.push(value);
    }
    let pn = buf::get_array_len(buf, true)?
        .ok_or_else(|| Error::protocol("null ListTransactions producer filters"))?;
    if pn > 8_192 || pn > buf.remaining() / 8 {
        return Err(Error::protocol(
            "ListTransactions producer count exceeds local input limits",
        ));
    }
    let mut producer_id_filters = Vec::with_capacity(pn);
    for _ in 0..pn {
        producer_id_filters.push(buf::get_i64(buf)?);
    }
    let duration_ms = if version >= 1 { buf::get_i64(buf)? } else { -1 };
    let transactional_id_pattern = if version >= 2 {
        list_transactions_bounded_string(buf, true, 256 * 1024)?
    } else {
        None
    };
    buf::skip_tagged_fields(buf)?;
    Ok(ListTransactionsRequestData {
        state_filters,
        producer_id_filters,
        duration_ms,
        transactional_id_pattern,
    })
}

/// Encode a ListTransactions v0–v2 response.
///
/// ThrottleTimeMs is JSON `0+` (`resp.throttle_time_ms`; JSON default
/// `0`). v0, v1 and v2 response bodies match. Kafka 4.0 `validVersions` is
/// `0-1`. This crate speaks 0–2. Top-level ErrorCode
/// is at bytes 4–5.
pub fn encode_list_transactions_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &ListTransactionsResponse,
) -> crate::error::Result<()> {
    let _flexible = list_transactions_flexible(version)?;
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_array_len(buf, true, Some(resp.unknown_state_filters.len()))?;
    for state in &resp.unknown_state_filters {
        buf::put_compact_string(buf, Some(state))?;
    }
    buf::put_array_len(buf, true, Some(resp.transaction_states.len()))?;
    for t in &resp.transaction_states {
        buf::put_compact_string(buf, Some(&t.transactional_id))?;
        buf.put_i64(t.producer_id);
        buf::put_compact_string(buf, Some(&t.transaction_state))?;
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ListTransactions response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire). Top-level ErrorCode
/// is at bytes 4–5.
pub fn decode_list_transactions_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ListTransactionsResponse> {
    let _flexible = list_transactions_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let un = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut unknown_state_filters = Vec::with_capacity(un);
    for _ in 0..un {
        unknown_state_filters.push(buf::get_compact_string(buf)?.unwrap_or_default());
    }
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut transaction_states = Vec::with_capacity(n);
    for _ in 0..n {
        let transactional_id = buf::get_compact_string(buf)?.unwrap_or_default();
        let producer_id = buf::get_i64(buf)?;
        let transaction_state = buf::get_compact_string(buf)?.unwrap_or_default();
        buf::skip_tagged_fields(buf)?;
        transaction_states.push(TransactionListing {
            transactional_id,
            producer_id,
            transaction_state,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(ListTransactionsResponse {
        throttle_time_ms,
        error_code,
        unknown_state_filters,
        transaction_states,
    })
}

#[cfg(test)]
mod tests;
