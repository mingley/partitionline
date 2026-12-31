//! Delegation token codecs: create, renew, expire and describe.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::write_java_bracket_list;
use crate::error::{Error, Result};
use crate::protocol::buf;

/// Java `KafkaPrincipal.toString` (`type:name`).
fn kafka_principal_as_string(principal_type: &str, principal_name: &str) -> String {
    format!("{principal_type}:{principal_name}")
}

/// Java `DelegationToken.hmacAsBase64String` (standard Base64 with padding).
fn encode_hmac_as_base64(hmac: &[u8]) -> String {
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, hmac)
}

/// Java `TokenInformation.toString`.
fn write_java_token_information<T: fmt::Display>(
    f: &mut fmt::Formatter<'_>,
    owner: &str,
    token_requester: &str,
    renewers: &[T],
    timestamps: (i64, i64, i64),
    token_id: &str,
) -> fmt::Result {
    let (issue_timestamp, max_timestamp, expiry_timestamp) = timestamps;
    f.write_str("TokenInformation{owner=")?;
    f.write_str(owner)?;
    f.write_str(", tokenRequester=")?;
    f.write_str(token_requester)?;
    f.write_str(", renewers=")?;
    write_java_bracket_list(f, renewers)?;
    f.write_str(", issueTimestamp=")?;
    write!(f, "{issue_timestamp}")?;
    f.write_str(", maxTimestamp=")?;
    write!(f, "{max_timestamp}")?;
    f.write_str(", expiryTimestamp=")?;
    write!(f, "{expiry_timestamp}")?;
    f.write_str(", tokenId='")?;
    f.write_str(token_id)?;
    f.write_str("'}")
}

/// Java `DelegationToken.toString` (`hmac=[*******]`).
fn write_java_delegation_token<T: fmt::Display>(
    f: &mut fmt::Formatter<'_>,
    owner: &str,
    token_requester: &str,
    renewers: &[T],
    timestamps: (i64, i64, i64),
    token_id: &str,
) -> fmt::Result {
    f.write_str("DelegationToken{tokenInformation=")?;
    write_java_token_information(f, owner, token_requester, renewers, timestamps, token_id)?;
    f.write_str(", hmac=[*******]}")
}

/// One renewer principal in a CreateDelegationToken (api 38) request.
///
/// Official JSON `CreatableRenewers` has PrincipalType and
/// PrincipalName only. There is no per-renewer ErrorCode.
/// [`std::fmt::Display`] is Java `KafkaPrincipal.toString` (`type:name`).
/// [`Self::USER_TYPE`] / [`Self::anonymous`] are Java
/// `KafkaPrincipal.USER_TYPE` / `ANONYMOUS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatableRenewer {
    /// Principal type (for example `User`).
    pub principal_type: String,
    /// Principal name.
    pub principal_name: String,
}

impl CreatableRenewer {
    /// Java `KafkaPrincipal.USER_TYPE`.
    pub const USER_TYPE: &'static str = "User";

    /// Java `KafkaPrincipal.ANONYMOUS` (`User:ANONYMOUS`).
    #[must_use]
    pub fn anonymous() -> Self {
        Self::new(Self::USER_TYPE, "ANONYMOUS")
    }

    /// Construct [`Self`].
    pub fn new(principal_type: impl Into<String>, principal_name: impl Into<String>) -> Self {
        Self {
            principal_type: principal_type.into(),
            principal_name: principal_name.into(),
        }
    }

    /// Java `KafkaPrincipal.getPrincipalType`.
    #[must_use]
    pub fn principal_type(&self) -> &str {
        self.principal_type.as_str()
    }

    /// Java `KafkaPrincipal.getName`.
    #[must_use]
    pub fn principal_name(&self) -> &str {
        self.principal_name.as_str()
    }
}

impl fmt::Display for CreatableRenewer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.principal_type, self.principal_name)
    }
}

/// CreateDelegationToken (api 38) v1–v3 request body.
///
/// Official Apache JSON (`apiKey: 38`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-3"`, `flexibleVersions: "2+"`).
/// Official JSON lists no `errorCodes`. Request has no ErrorCode
/// field. `OwnerPrincipalType` / `OwnerPrincipalName` are nullable
/// (v3+); null means the token request principal. `MaxLifetimeMs`
/// `-1` uses the server default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateDelegationTokenRequest {
    /// Token owner principal type (v3+; decode fills `None` on v1–v2).
    pub owner_principal_type: Option<String>,
    /// Token owner principal name (v3+; decode fills `None` on v1–v2).
    pub owner_principal_name: Option<String>,
    /// Principals allowed to renew the token.
    pub renewers: Vec<CreatableRenewer>,
    /// Maximum token lifetime in milliseconds.
    pub max_lifetime_ms: i64,
}

impl CreateDelegationTokenRequest {
    /// Construct [`Self`].
    pub fn new(
        owner_principal_type: Option<String>,
        owner_principal_name: Option<String>,
        renewers: Vec<CreatableRenewer>,
        max_lifetime_ms: i64,
    ) -> Self {
        Self {
            owner_principal_type,
            owner_principal_name,
            renewers,
            max_lifetime_ms,
        }
    }
}

impl Default for CreateDelegationTokenRequest {
    /// Java `CreateDelegationTokenOptions`: request principal, empty
    /// renewers, `max_lifetime_ms = -1` (broker default).
    fn default() -> Self {
        Self::new(None, None, Vec::new(), -1)
    }
}

impl CreateDelegationTokenRequest {
    /// Java `CreateDelegationTokenOptions` owner type (`None` is the
    /// request principal).
    #[must_use]
    pub fn owner_principal_type(&self) -> Option<&str> {
        self.owner_principal_type.as_deref()
    }

    /// Java `CreateDelegationTokenOptions` owner name (`None` is the
    /// request principal).
    #[must_use]
    pub fn owner_principal_name(&self) -> Option<&str> {
        self.owner_principal_name.as_deref()
    }

    /// Java `CreateDelegationTokenOptions.renewers`.
    #[must_use]
    pub fn renewers(&self) -> &[CreatableRenewer] {
        &self.renewers
    }

    /// Java `CreateDelegationTokenOptions.maxLifeTimeMs` (`-1` is broker
    /// default).
    #[must_use]
    pub fn max_lifetime_ms(&self) -> i64 {
        self.max_lifetime_ms
    }
}

/// CreateDelegationToken (api 38) v1–v3 response body.
///
/// Java `DelegationToken` plus `TokenInformation` (no `renewers` on
/// create). **ErrorCode is top-level**, first field — not after throttle.
/// Official JSON places `ThrottleTimeMs` last (`0+` INT32; encode writes
/// [`Self::throttle_time_ms`]; [`Self::new`] fills `0`). This is a single token,
/// not a token array: there is no first-token ErrorCode and no
/// first-renewer ErrorCode (renewers are request-only).
///
/// [`Self::error`] is Java `CreateDelegationTokenRequest.getErrorResponse`
/// (`prepareResponse` with `KafkaPrincipal.ANONYMOUS` owner and
/// requester). [`Self::prepare_response`] is the five-argument Java
/// `CreateDelegationTokenResponse.prepareResponse` overload (timestamps
/// `-1`, empty TokenId / Hmac).
///
/// [`Debug`] redacts [`Self::hmac`] (Java `DelegationToken.toString`
/// prints `hmac=[*******]`).
#[derive(Clone, PartialEq, Eq)]
pub struct CreateDelegationTokenResponse {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Principal type (for example `User`).
    pub principal_type: String,
    /// Principal name.
    pub principal_name: String,
    /// Token requester principal type (v3+; decode fills empty on v1–v2).
    pub token_requester_principal_type: String,
    /// Token requester principal name (v3+; decode fills empty on v1–v2).
    pub token_requester_principal_name: String,
    /// Issue time in milliseconds since the Unix epoch.
    pub issue_timestamp_ms: i64,
    /// Expiry time in milliseconds since the Unix epoch.
    pub expiry_timestamp_ms: i64,
    /// Maximum expiry in milliseconds since the Unix epoch.
    pub max_timestamp_ms: i64,
    /// Delegation token id.
    pub token_id: String,
    /// Token HMAC bytes.
    pub hmac: Vec<u8>,
    /// CreateDelegationToken `ThrottleTimeMs` (JSON `0+`). Last field
    /// after `Hmac`. JSON default is `0`.
    pub throttle_time_ms: i32,
}

impl CreateDelegationTokenResponse {
    /// Construct [`Self`].
    #[expect(
        clippy::too_many_arguments,
        reason = "wire type follows the Kafka spec field-for-field"
    )]
    pub fn new(
        error_code: i16,
        principal_type: impl Into<String>,
        principal_name: impl Into<String>,
        token_requester_principal_type: impl Into<String>,
        token_requester_principal_name: impl Into<String>,
        issue_timestamp_ms: i64,
        expiry_timestamp_ms: i64,
        max_timestamp_ms: i64,
        token_id: impl Into<String>,
        hmac: Vec<u8>,
    ) -> Self {
        Self {
            error_code,
            principal_type: principal_type.into(),
            principal_name: principal_name.into(),
            token_requester_principal_type: token_requester_principal_type.into(),
            token_requester_principal_name: token_requester_principal_name.into(),
            issue_timestamp_ms,
            expiry_timestamp_ms,
            max_timestamp_ms,
            token_id: token_id.into(),
            hmac,
            throttle_time_ms: 0,
        }
    }

    /// Java `CreateDelegationTokenResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `CreateDelegationTokenResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `errorCounts(error())` / `Collections.singletonMap`). Token
    /// fields are not counted. Crate [`Self::error`] stays
    /// `CreateDelegationTokenRequest.getErrorResponse`. Java
    /// `error()` is `Errors.forCode` only (identity on i16; not
    /// mapped). This is not Renew / Expire / DescribeDelegationToken
    /// `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Java `CreateDelegationTokenResponse.hasError`.
    ///
    /// `error() != NONE`. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). Crate [`Self::error`] stays
    /// `CreateDelegationTokenRequest.getErrorResponse`. This is not
    /// [`Self::error_counts`] / [`Self::prepare_response`] /
    /// DescribeDelegationToken `hasError`.
    #[must_use]
    pub const fn has_error(&self) -> bool {
        self.error_code != 0
    }

    /// Java `CreateDelegationTokenResponse.prepareResponse` (version,
    /// throttle, error, owner, requester).
    ///
    /// Sets ErrorCode, owner PrincipalType / PrincipalName, timestamps
    /// `-1`, empty TokenId, and empty Hmac. TokenRequester fields are
    /// copied from `requester` on v3+; below v3 they stay the JSON
    /// default (empty). Throttle is the JSON default (`0`) from
    /// [`Self::new`]; official Java also sets `throttleTimeMs` from
    /// the argument. [`encode_create_delegation_token_response`]
    /// writes `resp.throttle_time_ms`.
    #[must_use]
    pub fn prepare_response(
        version: i16,
        error_code: i16,
        owner: &CreatableRenewer,
        requester: &CreatableRenewer,
    ) -> Self {
        let (token_requester_principal_type, token_requester_principal_name) = if version > 2 {
            (
                requester.principal_type.as_str(),
                requester.principal_name.as_str(),
            )
        } else {
            ("", "")
        };
        Self::new(
            error_code,
            owner.principal_type.as_str(),
            owner.principal_name.as_str(),
            token_requester_principal_type,
            token_requester_principal_name,
            -1,
            -1,
            -1,
            "",
            Vec::new(),
        )
    }

    /// Java `CreateDelegationTokenRequest.getErrorResponse`.
    ///
    /// Calls [`Self::prepare_response`] with `KafkaPrincipal.ANONYMOUS`
    /// (`User:ANONYMOUS`) for owner and requester.
    #[must_use]
    pub fn error(version: i16, error_code: i16) -> Self {
        let anonymous = CreatableRenewer::anonymous();
        Self::prepare_response(version, error_code, &anonymous, &anonymous)
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `TokenInformation.owner` principal type.
    #[must_use]
    pub fn principal_type(&self) -> &str {
        self.principal_type.as_str()
    }

    /// Java `TokenInformation.owner` principal name.
    #[must_use]
    pub fn principal_name(&self) -> &str {
        self.principal_name.as_str()
    }

    /// Java `TokenInformation.ownerAsString`.
    #[must_use]
    pub fn owner_as_string(&self) -> String {
        kafka_principal_as_string(&self.principal_type, &self.principal_name)
    }

    /// Java `TokenInformation.tokenRequester` principal type.
    #[must_use]
    pub fn token_requester_principal_type(&self) -> &str {
        self.token_requester_principal_type.as_str()
    }

    /// Java `TokenInformation.tokenRequester` principal name.
    #[must_use]
    pub fn token_requester_principal_name(&self) -> &str {
        self.token_requester_principal_name.as_str()
    }

    /// Java `TokenInformation.tokenRequesterAsString`.
    #[must_use]
    pub fn token_requester_as_string(&self) -> String {
        kafka_principal_as_string(
            &self.token_requester_principal_type,
            &self.token_requester_principal_name,
        )
    }

    /// Java `TokenInformation.issueTimestamp`.
    #[must_use]
    pub fn issue_timestamp(&self) -> i64 {
        self.issue_timestamp_ms
    }

    /// Java `TokenInformation.expiryTimestamp`.
    #[must_use]
    pub fn expiry_timestamp(&self) -> i64 {
        self.expiry_timestamp_ms
    }

    /// Java `TokenInformation.maxTimestamp`.
    #[must_use]
    pub fn max_timestamp(&self) -> i64 {
        self.max_timestamp_ms
    }

    /// Java `TokenInformation.tokenId`.
    #[must_use]
    pub fn token_id(&self) -> &str {
        self.token_id.as_str()
    }

    /// Java `DelegationToken.hmac`.
    #[must_use]
    pub fn hmac(&self) -> &[u8] {
        &self.hmac
    }

    /// Java `DelegationToken.hmacAsBase64String`.
    #[must_use]
    pub fn hmac_as_base64_string(&self) -> String {
        encode_hmac_as_base64(&self.hmac)
    }

    /// CreateDelegationToken `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }
}

impl fmt::Debug for CreateDelegationTokenResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreateDelegationTokenResponse")
            .field("error_code", &self.error_code)
            .field("principal_type", &self.principal_type)
            .field("principal_name", &self.principal_name)
            .field(
                "token_requester_principal_type",
                &self.token_requester_principal_type,
            )
            .field(
                "token_requester_principal_name",
                &self.token_requester_principal_name,
            )
            .field("issue_timestamp_ms", &self.issue_timestamp_ms)
            .field("expiry_timestamp_ms", &self.expiry_timestamp_ms)
            .field("max_timestamp_ms", &self.max_timestamp_ms)
            .field("token_id", &self.token_id)
            .field("hmac", &"[*******]")
            .field("throttle_time_ms", &self.throttle_time_ms)
            .finish()
    }
}

///
/// v1 is classic. v2–v3 are flexible. Kafka 4.0 `validVersions` is
/// `1-3` (v0 removed). This crate speaks 1–3. v0 and v4+ are not
/// spoken.
fn create_delegation_token_flexible(version: i16) -> Result<bool> {
    match version {
        1 => Ok(false),
        2..=3 => Ok(true),
        other => Err(Error::protocol(format!(
            "CreateDelegationToken version {other} is not implemented"
        ))),
    }
}

/// CreateDelegationToken v1–3 (classic at v1; flexible from v2;
/// KIP-48 / KIP-373).
///
/// Official Apache JSON (`apiKey: 38`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-3"`, `flexibleVersions: "2+"`).
/// Official JSON lists **no** `errorCodes`. Official Java
/// `KafkaApis.handleCreateTokenRequest` validates the connection
/// (`allowTokenRequests` → `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED`
/// (64)), owner `CREATE_TOKENS`
/// (`DELEGATION_TOKEN_AUTHORIZATION_FAILED` (65)), and renewer
/// principal type (`INVALID_PRINCIPAL_TYPE` (67)), then
/// `forwardToController` — broker-side envelope forwarding, not a
/// client hop. Official Java `CreateDelegationTokenRequest.getErrorResponse`
/// writes `Errors.forException(e).code()` onto the **top-level**
/// ErrorCode. Official Java `KafkaAdminClient.createDelegationToken`
/// uses `LeastLoadedNodeProvider` (any broker). `NOT_COORDINATOR`
/// (16) is **not** listed. `NOT_CONTROLLER` (41) is **not** listed.
/// `NOT_LEADER_OR_FOLLOWER` (6) is **not** a client hop.
/// kafka-protocol 0.18.0 (`CreateDelegationTokenRequest` /
/// `CreateDelegationTokenResponse`, `VERSIONS` min=1 max=3). Kafka
/// 4.0 max is 3; this crate speaks 1–3. v0 was removed in Kafka 4.0.
/// v4+ is not spoken. Request encode used `features = ["client"]`;
/// response encode used `broker`. Request: compact nullable
/// `OwnerPrincipalType` / `OwnerPrincipalName` (v3+), `Renewers` of
/// `{PrincipalType STRING, PrincipalName STRING, tagged (v2+)}`,
/// `MaxLifetimeMs` INT64, tagged (v2+). Response: **top-level
/// `ErrorCode` INT16 first**, `PrincipalType`, `PrincipalName`,
/// `TokenRequesterPrincipalType` / `TokenRequesterPrincipalName`
/// (v3+), `IssueTimestampMs` INT64, `ExpiryTimestampMs` INT64,
/// `MaxTimestampMs` INT64, `TokenId`, `Hmac` BYTES, `ThrottleTimeMs`
/// INT32 last, tagged (v2+). v1–v2 omit owner and requester fields
/// (decode fills `None` / empty). **ErrorCode is top-level**, first
/// field — not after throttle, not a first-renewer field, and not a
/// first-token field. Measured independently from kafka-protocol
/// 0.18.0 (`broker` encodes the response) on leftover-empty fixture
/// throttle `0`, empty principals / token / hmac, error
/// `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED` (64) at **v3**: the
/// leftover-empty body is **37 bytes** and the top-level ErrorCode is
/// the INT16 at **bytes 0–1**. i16=64 hits only at byte 0. v2
/// leftover-empty is **35 bytes** (no requester strings). Classic
/// **v1** leftover-empty is **40 bytes**. There is no first-renewer
/// ErrorCode and no first-token ErrorCode. Do not assume bytes 4–5
/// from DescribeLogDirs / AssignReplicasToDirs / PushTelemetry /
/// GetTelemetrySubscriptions / ListConfigResources: this offset was
/// measured on this API's official first field. Not bytes 5–6
/// (DescribeTopicPartitions / ShareGroupDescribe), 7–8 (DeleteGroups
/// after GroupId; DescribeLogDirs first-directory), 8–9
/// (DescribeShareGroupOffsets), 12–13 (AlterReplicaLogDirs /
/// DescribeProducers first-partition), 27–28, or 45–46. Because 41
/// is not listed, 16 is not listed, and 6 is not a client hop, this
/// is broker-only: no FindCoordinator, no `key_type`, no controller
/// hop, no partition-leader hop. This is not a token store.
pub fn encode_create_delegation_token_request(
    buf: &mut BytesMut,
    version: i16,
    req: &CreateDelegationTokenRequest,
) -> crate::error::Result<()> {
    let flexible = create_delegation_token_flexible(version)?;
    if version >= 3 {
        buf::put_string(buf, flexible, req.owner_principal_type.as_deref())?;
        buf::put_string(buf, flexible, req.owner_principal_name.as_deref())?;
    }
    buf::put_array_len(buf, flexible, Some(req.renewers.len()))?;
    for renewer in &req.renewers {
        buf::put_string(buf, flexible, Some(&renewer.principal_type))?;
        buf::put_string(buf, flexible, Some(&renewer.principal_name))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf.put_i64(req.max_lifetime_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a CreateDelegationToken request.
pub fn decode_create_delegation_token_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<CreateDelegationTokenRequest> {
    let flexible = create_delegation_token_flexible(version)?;
    let (owner_principal_type, owner_principal_name) = if version >= 3 {
        (
            buf::get_string(buf, flexible)?,
            buf::get_string(buf, flexible)?,
        )
    } else {
        (None, None)
    };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut renewers = Vec::with_capacity(n);
    for _ in 0..n {
        let principal_type = buf::get_string(buf, flexible)?.unwrap_or_default();
        let principal_name = buf::get_string(buf, flexible)?.unwrap_or_default();
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        renewers.push(CreatableRenewer {
            principal_type,
            principal_name,
        });
    }
    let max_lifetime_ms = buf::get_i64(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(CreateDelegationTokenRequest {
        owner_principal_type,
        owner_principal_name,
        renewers,
        max_lifetime_ms,
    })
}

/// Encode a CreateDelegationToken response (v1–3). Requester
/// principal fields are v3+.
pub fn encode_create_delegation_token_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &CreateDelegationTokenResponse,
) -> crate::error::Result<()> {
    let flexible = create_delegation_token_flexible(version)?;
    buf.put_i16(resp.error_code);
    buf::put_string(buf, flexible, Some(&resp.principal_type))?;
    buf::put_string(buf, flexible, Some(&resp.principal_name))?;
    if version >= 3 {
        buf::put_string(buf, flexible, Some(&resp.token_requester_principal_type))?;
        buf::put_string(buf, flexible, Some(&resp.token_requester_principal_name))?;
    }
    buf.put_i64(resp.issue_timestamp_ms);
    buf.put_i64(resp.expiry_timestamp_ms);
    buf.put_i64(resp.max_timestamp_ms);
    buf::put_string(buf, flexible, Some(&resp.token_id))?;
    buf::put_bytes(buf, flexible, Some(&resp.hmac))?;
    buf.put_i32(resp.throttle_time_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a CreateDelegationToken response.
pub fn decode_create_delegation_token_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<CreateDelegationTokenResponse> {
    let flexible = create_delegation_token_flexible(version)?;
    let error_code = buf::get_i16(buf)?;
    let principal_type = buf::get_string(buf, flexible)?.unwrap_or_default();
    let principal_name = buf::get_string(buf, flexible)?.unwrap_or_default();
    let (token_requester_principal_type, token_requester_principal_name) = if version >= 3 {
        (
            buf::get_string(buf, flexible)?.unwrap_or_default(),
            buf::get_string(buf, flexible)?.unwrap_or_default(),
        )
    } else {
        (String::new(), String::new())
    };
    let issue_timestamp_ms = buf::get_i64(buf)?;
    let expiry_timestamp_ms = buf::get_i64(buf)?;
    let max_timestamp_ms = buf::get_i64(buf)?;
    let token_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let hmac = buf::get_bytes(buf, flexible)?.unwrap_or_default();
    let throttle_time_ms = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(CreateDelegationTokenResponse {
        error_code,
        principal_type,
        principal_name,
        token_requester_principal_type,
        token_requester_principal_name,
        issue_timestamp_ms,
        expiry_timestamp_ms,
        max_timestamp_ms,
        token_id,
        hmac,
        throttle_time_ms,
    })
}

/// RenewDelegationToken (api 39) v1–v2 request body.
///
/// Official Apache JSON (`apiKey: 39`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-2"`, `flexibleVersions: "2+"`).
/// Official JSON lists no `errorCodes`. Request has no ErrorCode
/// field. `Hmac` is the token HMAC (non-null BYTES). `RenewPeriodMs`
/// `-1` uses the server default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewDelegationTokenRequest {
    /// Token HMAC bytes.
    pub hmac: Vec<u8>,
    /// Renewal period in milliseconds.
    pub renew_period_ms: i64,
}

impl RenewDelegationTokenRequest {
    /// Construct [`Self`].
    pub fn new(hmac: Vec<u8>, renew_period_ms: i64) -> Self {
        Self {
            hmac,
            renew_period_ms,
        }
    }

    /// Java `renewDelegationToken` HMAC bytes.
    #[must_use]
    pub fn hmac(&self) -> &[u8] {
        &self.hmac
    }

    /// Java `RenewDelegationTokenOptions.renewTimePeriodMs` (`-1` is broker
    /// default).
    #[must_use]
    pub fn renew_period_ms(&self) -> i64 {
        self.renew_period_ms
    }

    /// Java `RenewDelegationTokenRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. `ExpiryTimestampMs` stays the JSON
    /// default (`0`). Request HMAC / RenewPeriodMs are not copied.
    /// ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`RenewDelegationTokenResponse::new`] fills `0`). Official Java
    /// `getErrorResponse` sets `throttleTimeMs` from the argument.
    /// ErrorCode is the first field; throttle is last. Java `error()` is
    /// `Errors.forCode` only (identity on i16; not mapped). This is not
    /// [`RenewDelegationTokenResponse::error_counts`] /
    /// CreateDelegationToken `getErrorResponse` / DescribeLogDirs
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> RenewDelegationTokenResponse {
        RenewDelegationTokenResponse::new(error_code, 0)
    }
}

/// RenewDelegationToken (api 39) v1–v2 response body.
///
/// **ErrorCode is top-level**, first field — not after throttle.
/// Official JSON places `ThrottleTimeMs` last (`0+` INT32; encode writes
/// [`Self::throttle_time_ms`]; [`Self::new`] fills `0`). This is a single token
/// expiry, not a token array: there is no first-token ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewDelegationTokenResponse {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Expiry time in milliseconds since the Unix epoch.
    pub expiry_timestamp_ms: i64,
    /// RenewDelegationToken `ThrottleTimeMs` (JSON `0+`). Last field
    /// after `ExpiryTimestampMs`. JSON default is `0`.
    pub throttle_time_ms: i32,
}

impl RenewDelegationTokenResponse {
    /// Construct [`Self`].
    pub fn new(error_code: i16, expiry_timestamp_ms: i64) -> Self {
        Self {
            error_code,
            expiry_timestamp_ms,
            throttle_time_ms: 0,
        }
    }

    /// Java `RenewDelegationTokenResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `RenewDelegationTokenResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `errorCounts(error())` / `Collections.singletonMap`). Expiry
    /// is not counted. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). This is not Create / Expire /
    /// DescribeDelegationToken `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Java `RenewDelegationTokenResponse.hasError`.
    ///
    /// `error() != NONE`. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). This is not [`Self::error_counts`]
    /// / getErrorResponse / Create / Expire / DescribeDelegationToken
    /// `hasError`.
    #[must_use]
    pub const fn has_error(&self) -> bool {
        self.error_code != 0
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `RenewDelegationTokenResult.expiryTimestamp`.
    #[must_use]
    pub fn expiry_timestamp(&self) -> i64 {
        self.expiry_timestamp_ms
    }

    /// RenewDelegationToken `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }
}

/// `true` when RenewDelegationToken `version` is flexible.
///
/// v1 is classic. v2 is flexible. Kafka 4.0 `validVersions` is `1-2`
/// (v0 removed). This crate speaks 1–2. v0 and v3+ are not spoken.
fn renew_delegation_token_flexible(version: i16) -> Result<bool> {
    match version {
        1 => Ok(false),
        2 => Ok(true),
        other => Err(Error::protocol(format!(
            "RenewDelegationToken version {other} is not implemented"
        ))),
    }
}

/// RenewDelegationToken v1–2 (classic at v1; flexible from v2;
/// KIP-48 / KIP-373).
///
/// Official Apache JSON (`apiKey: 39`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-2"`, `flexibleVersions: "2+"`).
/// Official JSON lists **no** `errorCodes`. Official Java
/// `KafkaApis.handleRenewTokenRequest` validates the connection
/// (`allowTokenRequests` → `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED`
/// (64)), then `forwardToController` — broker-side envelope
/// forwarding, not a client hop. Official Java
/// `RenewDelegationTokenResponseData` writes `Errors.forException` /
/// handler `setErrorCode` onto the **top-level** ErrorCode. Official
/// Java `KafkaAdminClient.renewDelegationToken` uses
/// `LeastLoadedNodeProvider` (any broker). `NOT_COORDINATOR` (16) is
/// **not** listed. `NOT_CONTROLLER` (41) is **not** listed.
/// `NOT_LEADER_OR_FOLLOWER` (6) is **not** a client hop.
/// kafka-protocol 0.18.0 (`RenewDelegationTokenRequest` /
/// `RenewDelegationTokenResponse`, `VERSIONS` min=1 max=2). Kafka
/// 4.0 max is 2; this crate speaks 1–2. v0 was removed in Kafka 4.0.
/// v3+ is not spoken. Same fields on v1 and v2. Request encode used
/// `features = ["client"]`; response encode used `broker`. Request:
/// `Hmac` BYTES, `RenewPeriodMs` INT64, tagged (v2+). Response:
/// **top-level `ErrorCode` INT16 first**, `ExpiryTimestampMs` INT64,
/// `ThrottleTimeMs` INT32 last, tagged (v2+). **ErrorCode is
/// top-level**, first field — not after throttle and not a
/// first-token field. Measured independently from kafka-protocol
/// 0.18.0 (`broker` encodes the response) on leftover-empty fixture
/// throttle `0`, expiry `0`, error
/// `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED` (64) at **v2**: the
/// leftover-empty body is **15 bytes** and the top-level ErrorCode is
/// the INT16 at **bytes 0–1**. i16=64 hits only at byte 0. Classic
/// **v1** leftover-empty is **14 bytes**. There is no first-token
/// ErrorCode. Do not assume bytes 0–1 from CreateDelegationToken
/// (different response, 37-byte empty-token body at v3): this offset
/// was measured on this API's official first field. Not bytes 4–5
/// from DescribeLogDirs / AssignReplicasToDirs / PushTelemetry /
/// GetTelemetrySubscriptions / ListConfigResources: this offset was
/// measured on this API's official first field. Not bytes 5–6
/// (DescribeTopicPartitions / ShareGroupDescribe), 7–8 (DeleteGroups
/// after GroupId; DescribeLogDirs first-directory), 8–9
/// (DescribeShareGroupOffsets), 12–13 (AlterReplicaLogDirs /
/// DescribeProducers first-partition), 27–28, or 45–46. Because 41
/// is not listed, 16 is not listed, and 6 is not a client hop, this
/// is broker-only: no FindCoordinator, no `key_type`, no controller
/// hop, no partition-leader hop. This is not a token store. Do not
/// copy CreateDelegationToken just because it is the previous slice.
pub fn encode_renew_delegation_token_request(
    buf: &mut BytesMut,
    version: i16,
    req: &RenewDelegationTokenRequest,
) -> crate::error::Result<()> {
    encode_renew_delegation_token_hmac(buf, version, &req.hmac, req.renew_period_ms)
}

/// Encode RenewDelegationToken from a borrowed HMAC.
pub(crate) fn encode_renew_delegation_token_hmac(
    buf: &mut BytesMut,
    version: i16,
    hmac: &[u8],
    renew_period_ms: i64,
) -> crate::error::Result<()> {
    let flexible = renew_delegation_token_flexible(version)?;
    encode_delegation_token_hmac_request(buf, flexible, hmac, renew_period_ms)
}

fn encode_delegation_token_hmac_request(
    buf: &mut BytesMut,
    flexible: bool,
    hmac: &[u8],
    period_ms: i64,
) -> crate::error::Result<()> {
    buf::put_bytes(buf, flexible, Some(hmac))?;
    buf.put_i64(period_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a RenewDelegationToken request.
pub fn decode_renew_delegation_token_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<RenewDelegationTokenRequest> {
    let flexible = renew_delegation_token_flexible(version)?;
    let hmac = buf::get_bytes(buf, flexible)?.unwrap_or_default();
    let renew_period_ms = buf::get_i64(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(RenewDelegationTokenRequest {
        hmac,
        renew_period_ms,
    })
}

/// Encode a RenewDelegationToken response (v1–2).
pub fn encode_renew_delegation_token_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &RenewDelegationTokenResponse,
) -> crate::error::Result<()> {
    let flexible = renew_delegation_token_flexible(version)?;
    buf.put_i16(resp.error_code);
    buf.put_i64(resp.expiry_timestamp_ms);
    buf.put_i32(resp.throttle_time_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a RenewDelegationToken response.
pub fn decode_renew_delegation_token_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<RenewDelegationTokenResponse> {
    let flexible = renew_delegation_token_flexible(version)?;
    let error_code = buf::get_i16(buf)?;
    let expiry_timestamp_ms = buf::get_i64(buf)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(RenewDelegationTokenResponse {
        error_code,
        expiry_timestamp_ms,
        throttle_time_ms,
    })
}

/// ExpireDelegationToken (api 40) v1–v2 request body.
///
/// Official Apache JSON (`apiKey: 40`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-2"`, `flexibleVersions: "2+"`).
/// Official JSON lists no `errorCodes`. Request has no ErrorCode
/// field. `Hmac` is the token HMAC (non-null BYTES).
/// `ExpiryTimePeriodMs` `-1` expires immediately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpireDelegationTokenRequest {
    /// Token HMAC bytes.
    pub hmac: Vec<u8>,
    /// Remaining lifetime in milliseconds (`-1` expires immediately).
    pub expiry_time_period_ms: i64,
}

impl ExpireDelegationTokenRequest {
    /// Construct [`Self`].
    pub fn new(hmac: Vec<u8>, expiry_time_period_ms: i64) -> Self {
        Self {
            hmac,
            expiry_time_period_ms,
        }
    }

    /// Java `expireDelegationToken` HMAC bytes.
    #[must_use]
    pub fn hmac(&self) -> &[u8] {
        &self.hmac
    }

    /// Java `ExpireDelegationTokenOptions.expiryTimePeriodMs` (`-1` expires
    /// immediately).
    #[must_use]
    pub fn expiry_time_period_ms(&self) -> i64 {
        self.expiry_time_period_ms
    }

    /// Java `ExpireDelegationTokenRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. `ExpiryTimestampMs` stays the JSON
    /// default (`0`). Request HMAC / ExpiryTimePeriodMs are not copied.
    /// ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`ExpireDelegationTokenResponse::new`] fills `0`). Official Java
    /// `getErrorResponse` sets `throttleTimeMs` from the argument.
    /// ErrorCode is the first field; throttle is last. Java `error()` is
    /// `Errors.forCode` only (identity on i16; not mapped). This is not
    /// [`ExpireDelegationTokenResponse::error_counts`] /
    /// RenewDelegationToken `getErrorResponse` / CreateDelegationToken
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> ExpireDelegationTokenResponse {
        ExpireDelegationTokenResponse::new(error_code, 0)
    }
}

/// ExpireDelegationToken (api 40) v1–v2 response body.
///
/// **ErrorCode is top-level**, first field — not after throttle.
/// Official JSON places `ThrottleTimeMs` last (`0+` INT32; encode writes
/// [`Self::throttle_time_ms`]; [`Self::new`] fills `0`). This is a single token
/// expiry, not a token array: there is no first-token ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpireDelegationTokenResponse {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Expiry time in milliseconds since the Unix epoch.
    pub expiry_timestamp_ms: i64,
    /// ExpireDelegationToken `ThrottleTimeMs` (JSON `0+`). Last field
    /// after `ExpiryTimestampMs`. JSON default is `0`.
    pub throttle_time_ms: i32,
}

impl ExpireDelegationTokenResponse {
    /// Construct [`Self`].
    pub fn new(error_code: i16, expiry_timestamp_ms: i64) -> Self {
        Self {
            error_code,
            expiry_timestamp_ms,
            throttle_time_ms: 0,
        }
    }

    /// Java `ExpireDelegationTokenResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `ExpireDelegationTokenResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `errorCounts(error())` / `Collections.singletonMap`). Expiry
    /// is not counted. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). This is not Create / Renew /
    /// DescribeDelegationToken `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Java `ExpireDelegationTokenResponse.hasError`.
    ///
    /// `error() != NONE`. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). This is not [`Self::error_counts`]
    /// / getErrorResponse / Create / Renew / DescribeDelegationToken
    /// `hasError`.
    #[must_use]
    pub const fn has_error(&self) -> bool {
        self.error_code != 0
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `ExpireDelegationTokenResult.expiryTimestamp`.
    #[must_use]
    pub fn expiry_timestamp(&self) -> i64 {
        self.expiry_timestamp_ms
    }

    /// ExpireDelegationToken `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }
}

/// `true` when ExpireDelegationToken `version` is flexible.
///
/// v1 is classic. v2 is flexible. Kafka 4.0 `validVersions` is `1-2`
/// (v0 removed). This crate speaks 1–2. v0 and v3+ are not spoken.
fn expire_delegation_token_flexible(version: i16) -> Result<bool> {
    match version {
        1 => Ok(false),
        2 => Ok(true),
        other => Err(Error::protocol(format!(
            "ExpireDelegationToken version {other} is not implemented"
        ))),
    }
}

/// ExpireDelegationToken v1–2 (classic at v1; flexible from v2;
/// KIP-48 / KIP-373).
///
/// Official Apache JSON (`apiKey: 40`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-2"`, `flexibleVersions: "2+"`).
/// Official JSON lists **no** `errorCodes`. Official Java
/// `KafkaApis.handleExpireTokenRequest` validates the connection
/// (`allowTokenRequests` → `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED`
/// (64)), then `forwardToController` — broker-side envelope
/// forwarding, not a client hop. Official Java
/// `ExpireDelegationTokenRequest.getErrorResponse` writes
/// `Errors.forException(e).code()` onto the **top-level** ErrorCode.
/// Official Java `KafkaAdminClient.expireDelegationToken` uses
/// `LeastLoadedNodeProvider` (any broker). `NOT_COORDINATOR` (16) is
/// **not** listed. `NOT_CONTROLLER` (41) is **not** listed.
/// `NOT_LEADER_OR_FOLLOWER` (6) is **not** a client hop.
/// kafka-protocol 0.18.0 (`ExpireDelegationTokenRequest` /
/// `ExpireDelegationTokenResponse`, `VERSIONS` min=1 max=2). Kafka
/// 4.0 max is 2; this crate speaks 1–2. v0 was removed in Kafka 4.0.
/// v3+ is not spoken. Same fields on v1 and v2. Request encode used
/// `features = ["client"]`; response encode used `broker`. Request:
/// `Hmac` BYTES, `ExpiryTimePeriodMs` INT64, tagged (v2+). Response:
/// **top-level `ErrorCode` INT16 first**, `ExpiryTimestampMs` INT64,
/// `ThrottleTimeMs` INT32 last, tagged (v2+). **ErrorCode is
/// top-level**, first field — not after throttle and not a
/// first-token field. Measured independently from kafka-protocol
/// 0.18.0 (`broker` encodes the response) on leftover-empty fixture
/// throttle `0`, expiry `0`, error
/// `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED` (64) at **v2**: the
/// leftover-empty body is **15 bytes** and the top-level ErrorCode is
/// the INT16 at **bytes 0–1**. i16=64 hits only at byte 0. Classic
/// **v1** leftover-empty is **14 bytes**. There is no first-token
/// ErrorCode. Do not assume bytes 0–1 from CreateDelegationToken
/// (different response, 37-byte empty-token body at v3) or
/// RenewDelegationToken (sibling API, independently measured): this
/// offset was measured on this API's official first field. Not bytes
/// 4–5 from DescribeLogDirs / AssignReplicasToDirs / PushTelemetry /
/// GetTelemetrySubscriptions / ListConfigResources: this offset was
/// measured on this API's official first field. Not bytes 5–6
/// (DescribeTopicPartitions / ShareGroupDescribe), 7–8 (DeleteGroups
/// after GroupId; DescribeLogDirs first-directory), 8–9
/// (DescribeShareGroupOffsets), 12–13 (AlterReplicaLogDirs /
/// DescribeProducers first-partition), 27–28, or 45–46. Because 41
/// is not listed, 16 is not listed, and 6 is not a client hop, this
/// is broker-only: no FindCoordinator, no `key_type`, no controller
/// hop, no partition-leader hop. This is not a token store. Do not
/// copy RenewDelegationToken just because it is the previous slice.
pub fn encode_expire_delegation_token_request(
    buf: &mut BytesMut,
    version: i16,
    req: &ExpireDelegationTokenRequest,
) -> crate::error::Result<()> {
    encode_expire_delegation_token_hmac(buf, version, &req.hmac, req.expiry_time_period_ms)
}

/// Encode ExpireDelegationToken from a borrowed HMAC.
pub(crate) fn encode_expire_delegation_token_hmac(
    buf: &mut BytesMut,
    version: i16,
    hmac: &[u8],
    expiry_time_period_ms: i64,
) -> crate::error::Result<()> {
    let flexible = expire_delegation_token_flexible(version)?;
    encode_delegation_token_hmac_request(buf, flexible, hmac, expiry_time_period_ms)
}

/// Decode an ExpireDelegationToken request.
pub fn decode_expire_delegation_token_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ExpireDelegationTokenRequest> {
    let flexible = expire_delegation_token_flexible(version)?;
    let hmac = buf::get_bytes(buf, flexible)?.unwrap_or_default();
    let expiry_time_period_ms = buf::get_i64(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(ExpireDelegationTokenRequest {
        hmac,
        expiry_time_period_ms,
    })
}

/// Encode an ExpireDelegationToken response (v1–2).
pub fn encode_expire_delegation_token_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &ExpireDelegationTokenResponse,
) -> crate::error::Result<()> {
    let flexible = expire_delegation_token_flexible(version)?;
    buf.put_i16(resp.error_code);
    buf.put_i64(resp.expiry_timestamp_ms);
    buf.put_i32(resp.throttle_time_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode an ExpireDelegationToken response.
pub fn decode_expire_delegation_token_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ExpireDelegationTokenResponse> {
    let flexible = expire_delegation_token_flexible(version)?;
    let error_code = buf::get_i16(buf)?;
    let expiry_timestamp_ms = buf::get_i64(buf)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(ExpireDelegationTokenResponse {
        error_code,
        expiry_timestamp_ms,
        throttle_time_ms,
    })
}

/// One owner principal in a DescribeDelegationToken (api 41) request.
///
/// Official JSON `Owners` has PrincipalType and PrincipalName only.
/// There is no per-owner ErrorCode. [`std::fmt::Display`] is Java
/// `KafkaPrincipal.toString` (`type:name`). [`Self::USER_TYPE`] /
/// [`Self::anonymous`] are Java `KafkaPrincipal.USER_TYPE` / `ANONYMOUS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeDelegationTokenOwner {
    /// Principal type (for example `User`).
    pub principal_type: String,
    /// Principal name.
    pub principal_name: String,
}

impl DescribeDelegationTokenOwner {
    /// Java `KafkaPrincipal.USER_TYPE`.
    pub const USER_TYPE: &'static str = "User";

    /// Java `KafkaPrincipal.ANONYMOUS` (`User:ANONYMOUS`).
    #[must_use]
    pub fn anonymous() -> Self {
        Self::new(Self::USER_TYPE, "ANONYMOUS")
    }

    /// Construct [`Self`].
    pub fn new(principal_type: impl Into<String>, principal_name: impl Into<String>) -> Self {
        Self {
            principal_type: principal_type.into(),
            principal_name: principal_name.into(),
        }
    }

    /// Java `KafkaPrincipal.getPrincipalType`.
    #[must_use]
    pub fn principal_type(&self) -> &str {
        self.principal_type.as_str()
    }

    /// Java `KafkaPrincipal.getName`.
    #[must_use]
    pub fn principal_name(&self) -> &str {
        self.principal_name.as_str()
    }
}

impl fmt::Display for DescribeDelegationTokenOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.principal_type, self.principal_name)
    }
}

/// DescribeDelegationToken (api 41) v1–v3 request body.
///
/// Official Apache JSON (`apiKey: 41`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-3"`, `flexibleVersions: "2+"`).
/// Official JSON lists no `errorCodes`. Request has no ErrorCode
/// field. `Owners` is a nullable array: null describes all tokens the
/// caller may see; empty describes none. Request layout is the same
/// on v1–v3 (classic at v1; compact plus tagged from v2).
/// [`Self::owners_list_empty`] is Java
/// `DescribeDelegationTokenRequest.ownersListEmpty` (`Some` empty is
/// true; `None` is every token).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeDelegationTokenRequest {
    /// Owner filter, or `None` for every token.
    pub owners: Option<Vec<DescribeDelegationTokenOwner>>,
}

impl DescribeDelegationTokenRequest {
    /// Construct [`Self`].
    pub fn new(owners: Option<Vec<DescribeDelegationTokenOwner>>) -> Self {
        Self { owners }
    }

    /// Java `DescribeDelegationTokenOptions.owners` (`None` is every
    /// visible token; empty describes none).
    #[must_use]
    pub fn owners(&self) -> Option<&[DescribeDelegationTokenOwner]> {
        self.owners.as_deref()
    }

    /// Java `DescribeDelegationTokenRequest.ownersListEmpty`.
    ///
    /// True when `Owners` is present and empty (`Some` empty). `None`
    /// (every visible token) is not empty.
    #[must_use]
    pub fn owners_list_empty(&self) -> bool {
        self.owners.as_ref().is_some_and(Vec::is_empty)
    }

    /// Java `DescribeDelegationTokenRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. Tokens stay empty (Java
    /// `DescribeDelegationTokenResponse(version, throttleTimeMs, error)`
    /// passes an empty list). Request Owners are not copied.
    /// ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`DescribeDelegationTokenResponse::new`] fills `0`). Official Java
    /// `getErrorResponse` sets `throttleTimeMs` from the argument.
    /// ErrorCode is the first field; throttle is last. Java `error()` is
    /// `Errors.forCode` only (identity on i16; not mapped). Empty Tokens
    /// means v3 TokenRequester fields are not on the wire. This is not
    /// [`Self::owners_list_empty`] /
    /// [`DescribeDelegationTokenResponse::error_counts`] /
    /// ExpireDelegationToken `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> DescribeDelegationTokenResponse {
        DescribeDelegationTokenResponse::new(error_code, Vec::new())
    }
}

impl Default for DescribeDelegationTokenRequest {
    /// Java `DescribeDelegationTokenOptions`: `owners` null (every
    /// visible token).
    fn default() -> Self {
        Self::new(None)
    }
}

/// One renewer principal on a described delegation token.
///
/// Official JSON `Renewers` has PrincipalType and PrincipalName only.
/// There is no per-renewer ErrorCode. [`std::fmt::Display`] is Java
/// `KafkaPrincipal.toString` (`type:name`). [`Self::USER_TYPE`] /
/// [`Self::anonymous`] are Java `KafkaPrincipal.USER_TYPE` / `ANONYMOUS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedDelegationTokenRenewer {
    /// Principal type (for example `User`).
    pub principal_type: String,
    /// Principal name.
    pub principal_name: String,
}

impl DescribedDelegationTokenRenewer {
    /// Java `KafkaPrincipal.USER_TYPE`.
    pub const USER_TYPE: &'static str = "User";

    /// Java `KafkaPrincipal.ANONYMOUS` (`User:ANONYMOUS`).
    #[must_use]
    pub fn anonymous() -> Self {
        Self::new(Self::USER_TYPE, "ANONYMOUS")
    }

    /// Construct [`Self`].
    pub fn new(principal_type: impl Into<String>, principal_name: impl Into<String>) -> Self {
        Self {
            principal_type: principal_type.into(),
            principal_name: principal_name.into(),
        }
    }

    /// Java `KafkaPrincipal.getPrincipalType`.
    #[must_use]
    pub fn principal_type(&self) -> &str {
        self.principal_type.as_str()
    }

    /// Java `KafkaPrincipal.getName`.
    #[must_use]
    pub fn principal_name(&self) -> &str {
        self.principal_name.as_str()
    }
}

impl fmt::Display for DescribedDelegationTokenRenewer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.principal_type, self.principal_name)
    }
}

/// One token in a DescribeDelegationToken (api 41) v1–v3 response.
///
/// Java `DelegationToken` plus `TokenInformation`. Official JSON `Tokens`
/// has no per-token ErrorCode. v3 adds TokenRequesterPrincipalType /
/// TokenRequesterPrincipalName (decode fills empty on v1–v2).
///
/// [`std::fmt::Display`] is Java `DelegationToken.toString` (nested
/// `TokenInformation.toString`; `hmac=[*******]`). [`Debug`] also
/// redacts [`Self::hmac`].
#[derive(Clone, PartialEq, Eq)]
pub struct DescribedDelegationToken {
    /// Principal type (for example `User`).
    pub principal_type: String,
    /// Principal name.
    pub principal_name: String,
    /// Token requester principal type (v3+; decode fills empty on v1–v2).
    pub token_requester_principal_type: String,
    /// Token requester principal name (v3+; decode fills empty on v1–v2).
    pub token_requester_principal_name: String,
    /// Issue time in milliseconds since the Unix epoch.
    pub issue_timestamp: i64,
    /// Expiry time in milliseconds since the Unix epoch.
    pub expiry_timestamp: i64,
    /// Maximum expiry in milliseconds since the Unix epoch.
    pub max_timestamp: i64,
    /// Delegation token id.
    pub token_id: String,
    /// Token HMAC bytes.
    pub hmac: Vec<u8>,
    /// Principals allowed to renew the token.
    pub renewers: Vec<DescribedDelegationTokenRenewer>,
}

impl DescribedDelegationToken {
    #[expect(
        clippy::too_many_arguments,
        reason = "wire type follows the Kafka spec field-for-field"
    )]
    /// Construct [`Self`].
    pub fn new(
        principal_type: impl Into<String>,
        principal_name: impl Into<String>,
        token_requester_principal_type: impl Into<String>,
        token_requester_principal_name: impl Into<String>,
        issue_timestamp: i64,
        expiry_timestamp: i64,
        max_timestamp: i64,
        token_id: impl Into<String>,
        hmac: Vec<u8>,
        renewers: Vec<DescribedDelegationTokenRenewer>,
    ) -> Self {
        Self {
            principal_type: principal_type.into(),
            principal_name: principal_name.into(),
            token_requester_principal_type: token_requester_principal_type.into(),
            token_requester_principal_name: token_requester_principal_name.into(),
            issue_timestamp,
            expiry_timestamp,
            max_timestamp,
            token_id: token_id.into(),
            hmac,
            renewers,
        }
    }

    /// Java `TokenInformation.owner` principal type.
    #[must_use]
    pub fn principal_type(&self) -> &str {
        self.principal_type.as_str()
    }

    /// Java `TokenInformation.owner` principal name.
    #[must_use]
    pub fn principal_name(&self) -> &str {
        self.principal_name.as_str()
    }

    /// Java `TokenInformation.ownerAsString`.
    #[must_use]
    pub fn owner_as_string(&self) -> String {
        kafka_principal_as_string(&self.principal_type, &self.principal_name)
    }

    /// Java `TokenInformation.tokenRequester` principal type.
    #[must_use]
    pub fn token_requester_principal_type(&self) -> &str {
        self.token_requester_principal_type.as_str()
    }

    /// Java `TokenInformation.tokenRequester` principal name.
    #[must_use]
    pub fn token_requester_principal_name(&self) -> &str {
        self.token_requester_principal_name.as_str()
    }

    /// Java `TokenInformation.tokenRequesterAsString`.
    #[must_use]
    pub fn token_requester_as_string(&self) -> String {
        kafka_principal_as_string(
            &self.token_requester_principal_type,
            &self.token_requester_principal_name,
        )
    }

    /// Java `TokenInformation.issueTimestamp`.
    #[must_use]
    pub fn issue_timestamp(&self) -> i64 {
        self.issue_timestamp
    }

    /// Java `TokenInformation.expiryTimestamp`.
    #[must_use]
    pub fn expiry_timestamp(&self) -> i64 {
        self.expiry_timestamp
    }

    /// Java `TokenInformation.maxTimestamp`.
    #[must_use]
    pub fn max_timestamp(&self) -> i64 {
        self.max_timestamp
    }

    /// Java `TokenInformation.tokenId`.
    #[must_use]
    pub fn token_id(&self) -> &str {
        self.token_id.as_str()
    }

    /// Java `DelegationToken.hmac`.
    #[must_use]
    pub fn hmac(&self) -> &[u8] {
        &self.hmac
    }

    /// Java `DelegationToken.hmacAsBase64String`.
    #[must_use]
    pub fn hmac_as_base64_string(&self) -> String {
        encode_hmac_as_base64(&self.hmac)
    }

    /// Java `TokenInformation.renewers`.
    #[must_use]
    pub fn renewers(&self) -> &[DescribedDelegationTokenRenewer] {
        &self.renewers
    }

    /// Java `TokenInformation.renewersAsString`.
    #[must_use]
    pub fn renewers_as_string(&self) -> Vec<String> {
        self.renewers.iter().map(ToString::to_string).collect()
    }

    /// Java `TokenInformation.ownerOrRenewer`.
    #[must_use]
    pub fn owner_or_renewer(&self, principal_type: &str, principal_name: &str) -> bool {
        (self.principal_type == principal_type && self.principal_name == principal_name)
            || (self.token_requester_principal_type == principal_type
                && self.token_requester_principal_name == principal_name)
            || self
                .renewers
                .iter()
                .any(|r| r.principal_type == principal_type && r.principal_name == principal_name)
    }
}

impl fmt::Display for DescribedDelegationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let owner = self.owner_as_string();
        let token_requester = self.token_requester_as_string();
        write_java_delegation_token(
            f,
            owner.as_str(),
            token_requester.as_str(),
            &self.renewers,
            (
                self.issue_timestamp,
                self.max_timestamp,
                self.expiry_timestamp,
            ),
            self.token_id.as_str(),
        )
    }
}

impl fmt::Debug for DescribedDelegationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DescribedDelegationToken")
            .field("principal_type", &self.principal_type)
            .field("principal_name", &self.principal_name)
            .field(
                "token_requester_principal_type",
                &self.token_requester_principal_type,
            )
            .field(
                "token_requester_principal_name",
                &self.token_requester_principal_name,
            )
            .field("issue_timestamp", &self.issue_timestamp)
            .field("expiry_timestamp", &self.expiry_timestamp)
            .field("max_timestamp", &self.max_timestamp)
            .field("token_id", &self.token_id)
            .field("hmac", &"[*******]")
            .field("renewers", &self.renewers)
            .finish()
    }
}

///
/// **ErrorCode is top-level**, first field — not after throttle and
/// not a first-token field. Official JSON places `Tokens` next and
/// `ThrottleTimeMs` last (`0+` INT32; encode writes
/// [`Self::throttle_time_ms`]; [`Self::new`] fills `0`). Empty Tokens is
/// not a first-token ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeDelegationTokenResponse {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Delegation tokens.
    pub tokens: Vec<DescribedDelegationToken>,
    /// DescribeDelegationToken `ThrottleTimeMs` (JSON `0+`). Last field
    /// after `Tokens`. JSON default is `0`.
    pub throttle_time_ms: i32,
}

impl DescribeDelegationTokenResponse {
    /// Construct [`Self`].
    pub fn new(error_code: i16, tokens: Vec<DescribedDelegationToken>) -> Self {
        Self {
            error_code,
            tokens,
            throttle_time_ms: 0,
        }
    }

    /// Java `DescribeDelegationTokenResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `DescribeDelegationTokenResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `errorCounts(error())` / `Collections.singletonMap`). Tokens
    /// are not counted (no per-token `errorCode`). Java `error()` is
    /// `Errors.forCode` only (identity on i16; not mapped). This is
    /// not Create / Renew / ExpireDelegationToken `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `describeDelegationToken` tokens (`DelegationToken` list).
    #[must_use]
    pub fn tokens(&self) -> &[DescribedDelegationToken] {
        &self.tokens
    }

    /// Java `DescribeDelegationTokenResponse.hasError`.
    ///
    /// `error() != NONE`. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). This is not [`Self::error_counts`]
    /// / [`Self::tokens`] / getErrorResponse / Create / Renew /
    /// ExpireDelegationToken `hasError`.
    #[must_use]
    pub const fn has_error(&self) -> bool {
        self.error_code != 0
    }

    /// DescribeDelegationToken `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }
}

/// `true` when DescribeDelegationToken `version` is flexible.
///
/// v1 is classic. v2–v3 are flexible. Kafka 4.0 `validVersions` is
/// `1-3` (v0 removed). This crate speaks 1–3. v0 and v4+ are not
/// spoken.
fn describe_delegation_token_flexible(version: i16) -> Result<bool> {
    match version {
        1 => Ok(false),
        2..=3 => Ok(true),
        other => Err(Error::protocol(format!(
            "DescribeDelegationToken version {other} is not implemented"
        ))),
    }
}

/// DescribeDelegationToken v1–3 (classic at v1; flexible from v2;
/// TokenRequester v3; KIP-48 / KIP-373).
///
/// Official Apache JSON (`apiKey: 41`, request `listeners: ["broker",
/// "controller"]`, `validVersions: "1-3"`, `flexibleVersions: "2+"`).
/// Official JSON lists **no** `errorCodes`. Official Java
/// `KafkaApis.handleDescribeTokensRequest` answers on the connected
/// broker: `allowTokenRequests` →
/// `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED` (64), disabled manager →
/// `DELEGATION_TOKEN_AUTH_DISABLED`, empty owners → empty Tokens,
/// otherwise `tokenManager.getTokens`. It does **not** call
/// `forwardToController`. Official Java
/// `DescribeDelegationTokenRequest.getErrorResponse` writes
/// `Errors.forException(e).code()` onto the **top-level** ErrorCode.
/// Official Java `KafkaAdminClient.describeDelegationToken` uses
/// `LeastLoadedNodeProvider` (any broker). Official `ApiKeys` marks
/// Create/Renew/Expire forwardable; DescribeDelegationToken is **not**
/// forwardable. `NOT_COORDINATOR` (16) is **not** listed.
/// `NOT_CONTROLLER` (41) is **not** listed. apiKey 41 and error code
/// 41 collide numerically; the apiKey is not a hop.
/// `NOT_LEADER_OR_FOLLOWER` (6) is **not** a client hop.
/// kafka-protocol 0.18.0 (`DescribeDelegationTokenRequest` /
/// `DescribeDelegationTokenResponse`, `VERSIONS` min=1 max=3). Kafka
/// 4.0 max is 3; this crate speaks 1–3. v0 was removed in Kafka 4.0.
/// v4+ is not spoken. Request encode used `features = ["client"]`;
/// response encode used `broker`. Request: nullable `Owners` of
/// `{PrincipalType STRING, PrincipalName STRING, tagged (v2+)}`,
/// tagged (v2+). Response: **top-level `ErrorCode` INT16 first**,
/// `Tokens` of principals / requester (v3+) / timestamps / TokenId /
/// Hmac / Renewers, `ThrottleTimeMs` INT32 last, tagged (v2+).
/// **ErrorCode is top-level**, first field — not after throttle and
/// not a first-token field. Measured independently from
/// kafka-protocol 0.18.0 (`broker` encodes the response) on
/// leftover-empty fixture throttle `0`, empty Tokens, error
/// `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED` (64) at **v3**: the
/// leftover-empty body is **8 bytes** and the top-level ErrorCode is
/// the INT16 at **bytes 0–1**. i16=64 hits only at byte 0. v2
/// leftover-empty empty-Tokens is also **8 bytes**. Classic **v1**
/// leftover-empty is **10 bytes**. There is no first-token ErrorCode.
/// Do not assume bytes 0–1 from CreateDelegationToken (37-byte
/// empty-token body), RenewDelegationToken, or ExpireDelegationToken
/// (15-byte leftover-empty body): this offset was measured on this
/// API's official first field. Not bytes 4–5 from DescribeLogDirs /
/// AssignReplicasToDirs / PushTelemetry /
/// GetTelemetrySubscriptions / ListConfigResources: this offset was
/// measured on this API's official first field. Not bytes 5–6
/// (DescribeTopicPartitions / ShareGroupDescribe), 7–8 (DeleteGroups
/// after GroupId; DescribeLogDirs first-directory), 8–9
/// (DescribeShareGroupOffsets), 12–13 (AlterReplicaLogDirs /
/// DescribeProducers first-partition), 27–28, or 45–46. Because 41
/// is not listed, 16 is not listed, and 6 is not a client hop, this
/// is broker-only: no FindCoordinator, no `key_type`, no controller
/// hop, no partition-leader hop. This is not a token store. Do not
/// copy ExpireDelegationToken just because it is the previous slice.
pub fn encode_describe_delegation_token_request(
    buf: &mut BytesMut,
    version: i16,
    req: &DescribeDelegationTokenRequest,
) -> crate::error::Result<()> {
    let flexible = describe_delegation_token_flexible(version)?;
    buf::put_array_len(buf, flexible, req.owners.as_ref().map(Vec::len))?;
    if let Some(owners) = &req.owners {
        for owner in owners {
            buf::put_string(buf, flexible, Some(&owner.principal_type))?;
            buf::put_string(buf, flexible, Some(&owner.principal_name))?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeDelegationToken request.
pub fn decode_describe_delegation_token_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribeDelegationTokenRequest> {
    let flexible = describe_delegation_token_flexible(version)?;
    let owners = match buf::get_array_len(buf, flexible)? {
        None => None,
        Some(n) => {
            let mut owners = Vec::with_capacity(n);
            for _ in 0..n {
                let principal_type = buf::get_string(buf, flexible)?.unwrap_or_default();
                let principal_name = buf::get_string(buf, flexible)?.unwrap_or_default();
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                owners.push(DescribeDelegationTokenOwner {
                    principal_type,
                    principal_name,
                });
            }
            Some(owners)
        }
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(DescribeDelegationTokenRequest { owners })
}

/// Encode a DescribeDelegationToken response (v1–3). Requester
/// principal fields are v3+.
pub fn encode_describe_delegation_token_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &DescribeDelegationTokenResponse,
) -> crate::error::Result<()> {
    let flexible = describe_delegation_token_flexible(version)?;
    buf.put_i16(resp.error_code);
    buf::put_array_len(buf, flexible, Some(resp.tokens.len()))?;
    for token in &resp.tokens {
        buf::put_string(buf, flexible, Some(&token.principal_type))?;
        buf::put_string(buf, flexible, Some(&token.principal_name))?;
        if version >= 3 {
            buf::put_string(buf, flexible, Some(&token.token_requester_principal_type))?;
            buf::put_string(buf, flexible, Some(&token.token_requester_principal_name))?;
        }
        buf.put_i64(token.issue_timestamp);
        buf.put_i64(token.expiry_timestamp);
        buf.put_i64(token.max_timestamp);
        buf::put_string(buf, flexible, Some(&token.token_id))?;
        buf::put_bytes(buf, flexible, Some(&token.hmac))?;
        buf::put_array_len(buf, flexible, Some(token.renewers.len()))?;
        for renewer in &token.renewers {
            buf::put_string(buf, flexible, Some(&renewer.principal_type))?;
            buf::put_string(buf, flexible, Some(&renewer.principal_name))?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf.put_i32(resp.throttle_time_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeDelegationToken response.
pub fn decode_describe_delegation_token_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribeDelegationTokenResponse> {
    let flexible = describe_delegation_token_flexible(version)?;
    let error_code = buf::get_i16(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut tokens = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        let principal_type = buf::get_string(buf, flexible)?.unwrap_or_default();
        let principal_name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let (token_requester_principal_type, token_requester_principal_name) = if version >= 3 {
            (
                buf::get_string(buf, flexible)?.unwrap_or_default(),
                buf::get_string(buf, flexible)?.unwrap_or_default(),
            )
        } else {
            (String::new(), String::new())
        };
        let issue_timestamp = buf::get_i64(buf)?;
        let expiry_timestamp = buf::get_i64(buf)?;
        let max_timestamp = buf::get_i64(buf)?;
        let token_id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let hmac = buf::get_bytes(buf, flexible)?.unwrap_or_default();
        let rn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut renewers = Vec::with_capacity(rn.min(256));
        for _ in 0..rn {
            let principal_type = buf::get_string(buf, flexible)?.unwrap_or_default();
            let principal_name = buf::get_string(buf, flexible)?.unwrap_or_default();
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            renewers.push(DescribedDelegationTokenRenewer {
                principal_type,
                principal_name,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        tokens.push(DescribedDelegationToken {
            principal_type,
            principal_name,
            token_requester_principal_type,
            token_requester_principal_name,
            issue_timestamp,
            expiry_timestamp,
            max_timestamp,
            token_id,
            hmac,
            renewers,
        });
    }
    let throttle_time_ms = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(DescribeDelegationTokenResponse {
        error_code,
        tokens,
        throttle_time_ms,
    })
}

#[cfg(test)]
mod tests;
