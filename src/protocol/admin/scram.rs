//! SCRAM credential codecs: AlterUserScramCredentials and DescribeUserScramCredentials.

use std::collections::{BTreeSet, HashMap};
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::write_java_bracket_list;
use crate::error::Result;
use crate::protocol::buf;

/// Kafka SCRAM mechanism id (KIP-554 / `ScramMechanism`).
pub const SCRAM_UNKNOWN: i8 = 0;

/// Kafka SCRAM mechanism id (KIP-554 / `ScramMechanism`).
pub const SCRAM_SHA_256: i8 = 1;

/// Kafka SCRAM mechanism id (KIP-554 / `ScramMechanism`).
pub const SCRAM_SHA_512: i8 = 2;

/// Kafka SCRAM mechanism (`ScramMechanism` on the wire).
///
/// [`std::fmt::Display`] is Java `ScramMechanism.toString` (`SCRAM_SHA_256`).
/// [`Self::mechanism_name`] is the SASL name (`SCRAM-SHA-256`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum ScramMechanism {
    /// Java `UNKNOWN`.
    Unknown = 0,
    /// SCRAM-SHA-256.
    Sha256 = 1,
    /// SCRAM-SHA-512.
    Sha512 = 2,
}

impl From<ScramMechanism> for i8 {
    fn from(mech: ScramMechanism) -> Self {
        mech as i8
    }
}

impl ScramMechanism {
    /// Java `ScramMechanism.type`.
    #[must_use]
    pub const fn id(self) -> i8 {
        self as i8
    }

    /// Java `ScramMechanism.fromType` (out of range is [`Self::Unknown`]).
    #[must_use]
    pub const fn from_id(id: i8) -> Self {
        match id {
            1 => Self::Sha256,
            2 => Self::Sha512,
            _ => Self::Unknown,
        }
    }

    /// Java `ScramMechanism.fromMechanismName` (exact SASL name; unknown is [`Self::Unknown`]).
    #[must_use]
    pub fn from_mechanism_name(name: &str) -> Self {
        match name {
            "UNKNOWN" => Self::Unknown,
            "SCRAM-SHA-256" => Self::Sha256,
            "SCRAM-SHA-512" => Self::Sha512,
            _ => Self::Unknown,
        }
    }

    /// Java `ScramMechanism.mechanismName` (`toString` with `_` → `-`).
    #[must_use]
    pub const fn mechanism_name(self) -> &'static str {
        match self {
            Self::Unknown => "UNKNOWN",
            Self::Sha256 => "SCRAM-SHA-256",
            Self::Sha512 => "SCRAM-SHA-512",
        }
    }

    /// Java `ScramMechanism.toString` (`SCRAM_SHA_256`, not the SASL name).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "UNKNOWN",
            Self::Sha256 => "SCRAM_SHA_256",
            Self::Sha512 => "SCRAM_SHA_512",
        }
    }
}

impl fmt::Display for ScramMechanism {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One SCRAM credential to remove (AlterUserScramCredentials v0).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCredentialDeletion {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// SCRAM mechanism id (`SCRAM_SHA_256` / `SCRAM_SHA_512`).
    pub mechanism: i8,
}

/// One SCRAM credential to insert or replace (AlterUserScramCredentials v0).
///
/// `salt` / `salted_password` are caller-supplied bytes. This type does not
/// hash a password. `Debug` redacts those fields.
#[derive(Clone, PartialEq, Eq)]
pub struct ScramCredentialUpsertion {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// SCRAM mechanism id (`SCRAM_SHA_256` / `SCRAM_SHA_512`).
    pub mechanism: i8,
    /// SCRAM iteration count.
    pub iterations: i32,
    /// SCRAM salt.
    pub salt: Vec<u8>,
    /// SCRAM salted password.
    pub salted_password: Vec<u8>,
}

impl fmt::Debug for ScramCredentialUpsertion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScramCredentialUpsertion")
            .field("name", &self.name)
            .field("mechanism", &self.mechanism)
            .field("iterations", &self.iterations)
            .field("salt", &"<redacted>")
            .field("salted_password", &"<redacted>")
            .finish()
    }
}

/// Per-user result of AlterUserScramCredentials v0.
///
/// [`Self::error`] / [`Self::error_results`] are Java
/// `AlterUserScramCredentialsRequest.getErrorResponse` (one user /
/// unique sorted names from Deletions and Upsertions).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterUserScramCredentialsResult {
    /// SCRAM user name.
    pub user: String,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl AlterUserScramCredentialsResult {
    /// Java `AlterUserScramCredentialsRequest.getErrorResponse` one user.
    ///
    /// Sets `User` and `ErrorCode`. `ErrorMessage` is the JSON default
    /// (null); official Java also sets the English `Errors.message`
    /// string. Throttle on the response is the JSON default (`0`).
    #[must_use]
    pub fn error(user: impl Into<String>, error_code: i16) -> Self {
        Self {
            user: user.into(),
            error_code,
            error_message: None,
        }
    }

    /// Java `AlterUserScramCredentialsRequest.getErrorResponse` Results.
    ///
    /// Unique user names from Deletions then Upsertions, sorted, each
    /// through [`Self::error`].
    #[must_use]
    pub fn error_results(
        deletions: &[ScramCredentialDeletion],
        upsertions: &[ScramCredentialUpsertion],
        error_code: i16,
    ) -> Vec<Self> {
        let mut users = BTreeSet::new();
        for d in deletions {
            let _ = users.insert(d.name.clone());
        }
        for u in upsertions {
            let _ = users.insert(u.name.clone());
        }
        users
            .into_iter()
            .map(|user| Self::error(user, error_code))
            .collect()
    }

    /// SCRAM user name.
    #[must_use]
    pub fn user(&self) -> &str {
        self.user.as_str()
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }
}

/// Java `AlterUserScramCredentialsResponse` helpers.
pub struct AlterUserScramCredentialsResponse;

impl AlterUserScramCredentialsResponse {
    /// Java `AlterUserScramCredentialsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        true
    }

    /// Java `AlterUserScramCredentialsResponse.errorCounts`.
    ///
    /// Counts per-user result error codes (including `NONE`). There is
    /// no top-level `errorCode`.
    #[must_use]
    pub fn error_counts(results: &[AlterUserScramCredentialsResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for result in results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// AlterUserScramCredentials v0 (flexible from v0; KIP-554).
///
/// Official Apache JSON (`apiKey: 51`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`) and kafka-protocol 0.18.0: compact
/// `Deletions` of `{Name, Mechanism, tagged}`, compact `Upsertions` of
/// `{Name, Mechanism, Iterations, Salt, SaltedPassword, tagged}`, then
/// tagged. No timeout field. Response: `ThrottleTimeMs` INT32, compact
/// `Results` of `{User, ErrorCode, ErrorMessage, tagged}`, tagged. There
/// is no top-level `error_code` — 41 is on each result, after throttle,
/// the compact results length, and that result's compact `User`.
pub fn encode_alter_user_scram_credentials_request(
    buf: &mut BytesMut,
    deletions: &[ScramCredentialDeletion],
    upsertions: &[ScramCredentialUpsertion],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(deletions.len()))?;
    for deletion in deletions {
        buf::put_compact_string(buf, Some(&deletion.name))?;
        buf.put_i8(deletion.mechanism);
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_array_len(buf, true, Some(upsertions.len()))?;
    for upsertion in upsertions {
        buf::put_compact_string(buf, Some(&upsertion.name))?;
        buf.put_i8(upsertion.mechanism);
        buf.put_i32(upsertion.iterations);
        buf::put_compact_bytes(buf, Some(&upsertion.salt))?;
        buf::put_compact_bytes(buf, Some(&upsertion.salted_password))?;
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an AlterUserScramCredentials request.
pub fn decode_alter_user_scram_credentials_request<B: Buf>(
    buf: &mut B,
) -> Result<(Vec<ScramCredentialDeletion>, Vec<ScramCredentialUpsertion>)> {
    let n_del = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut deletions = Vec::with_capacity(n_del);
    for _ in 0..n_del {
        let name = buf::get_compact_string(buf)?.unwrap_or_default();
        let mechanism = buf::get_i8(buf)?;
        buf::skip_tagged_fields(buf)?;
        deletions.push(ScramCredentialDeletion { name, mechanism });
    }
    let n_up = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut upsertions = Vec::with_capacity(n_up);
    for _ in 0..n_up {
        let name = buf::get_compact_string(buf)?.unwrap_or_default();
        let mechanism = buf::get_i8(buf)?;
        let iterations = buf::get_i32(buf)?;
        let salt = buf::get_compact_bytes(buf)?.unwrap_or_default();
        let salted_password = buf::get_compact_bytes(buf)?.unwrap_or_default();
        buf::skip_tagged_fields(buf)?;
        upsertions.push(ScramCredentialUpsertion {
            name,
            mechanism,
            iterations,
            salt,
            salted_password,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok((deletions, upsertions))
}

/// Encode an AlterUserScramCredentials response.
///
/// ThrottleTimeMs is the JSON default (`0`) on spoken v0 (JSON `0+`).
pub fn encode_alter_user_scram_credentials_response(
    buf: &mut BytesMut,
    results: &[AlterUserScramCredentialsResult],
) -> crate::error::Result<()> {
    encode_alter_user_scram_credentials_response_with_throttle(buf, results, 0)
}

/// Encode AlterUserScramCredentials v0 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on spoken v0. Kafka 4.0
/// `validVersions` is `"0"`. This crate speaks 0. v1+ is not spoken.
pub fn encode_alter_user_scram_credentials_response_with_throttle(
    buf: &mut BytesMut,
    results: &[AlterUserScramCredentialsResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, true, Some(results.len()))?;
    for r in results {
        buf::put_compact_string(buf, Some(&r.user))?;
        buf.put_i16(r.error_code);
        buf::put_compact_string(buf, r.error_message.as_deref())?;
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an AlterUserScramCredentials response.
///
/// Returns `(results, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). There is no top-level ErrorCode.
pub fn decode_alter_user_scram_credentials_response<B: Buf>(
    buf: &mut B,
) -> Result<(Vec<AlterUserScramCredentialsResult>, i32)> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let user = buf::get_compact_string(buf)?.unwrap_or_default();
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_compact_string(buf)?;
        buf::skip_tagged_fields(buf)?;
        results.push(AlterUserScramCredentialsResult {
            user,
            error_code,
            error_message,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok((results, throttle_time_ms))
}

/// One SCRAM mechanism + iteration count (DescribeUserScramCredentials v0).
///
/// Fixture metadata only. This is not a credential store and does not
/// carry salt or salted password. [`std::fmt::Display`] is Java
/// `ScramCredentialInfo.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCredentialInfo {
    /// SCRAM mechanism id (`SCRAM_SHA_256` / `SCRAM_SHA_512`).
    pub mechanism: i8,
    /// SCRAM iteration count.
    pub iterations: i32,
}

impl ScramCredentialInfo {
    /// Java `ScramCredentialInfo(mechanism, iterations)`.
    #[must_use]
    pub fn new(mechanism: impl Into<i8>, iterations: i32) -> Self {
        Self {
            mechanism: mechanism.into(),
            iterations,
        }
    }

    /// Java `ScramCredentialInfo.mechanism`.
    #[must_use]
    pub fn mechanism(&self) -> ScramMechanism {
        ScramMechanism::from_id(self.mechanism)
    }

    /// Java `ScramCredentialInfo.iterations`.
    #[must_use]
    pub fn iterations(&self) -> i32 {
        self.iterations
    }
}

impl fmt::Display for ScramCredentialInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScramCredentialInfo{mechanism=")?;
        write!(f, "{}", self.mechanism())?;
        f.write_str(", iterations=")?;
        write!(f, "{}", self.iterations)?;
        f.write_str("}")
    }
}

/// Per-user result of DescribeUserScramCredentials v0.
///
/// [`std::fmt::Display`] is Java `UserScramCredentialsDescription.toString`.
/// [`Self::error`] / [`Self::error_results`] are Java
/// `DescribeUserScramCredentialsRequest.getErrorResponse` one result /
/// `nCopies`. Request user names are not copied (`User` stays the JSON
/// default, empty).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeUserScramCredentialsResult {
    /// SCRAM user name.
    pub user: String,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// SCRAM credentials for this user.
    pub credential_infos: Vec<ScramCredentialInfo>,
}

impl DescribeUserScramCredentialsResult {
    /// Java `DescribeUserScramCredentialsRequest.getErrorResponse` one result.
    ///
    /// Sets `ErrorCode`. `User` stays the JSON default (empty);
    /// `CredentialInfos` stays empty; `ErrorMessage` is the JSON default
    /// (null). Official Java also sets the English `Errors.message`
    /// string. Request user names are not copied.
    #[must_use]
    pub fn error(error_code: i16) -> Self {
        Self {
            user: String::new(),
            error_code,
            error_message: None,
            credential_infos: Vec::new(),
        }
    }

    /// Java `DescribeUserScramCredentialsRequest.getErrorResponse` Results
    /// (`nCopies` of [`Self::error`]; request names are not copied).
    #[must_use]
    pub fn error_results(n: usize, error_code: i16) -> Vec<Self> {
        vec![Self::error(error_code); n]
    }

    /// Java `UserScramCredentialsDescription.name`.
    #[must_use]
    pub fn user(&self) -> &str {
        self.user.as_str()
    }

    /// Per-user error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Java `UserScramCredentialsDescription.credentialInfos`.
    #[must_use]
    pub fn credential_infos(&self) -> &[ScramCredentialInfo] {
        &self.credential_infos
    }
}

impl fmt::Display for DescribeUserScramCredentialsResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UserScramCredentialsDescription{name='")?;
        f.write_str(&self.user)?;
        f.write_str("', credentialInfos=")?;
        write_java_bracket_list(f, &self.credential_infos)?;
        f.write_str("}")
    }
}

/// DescribeUserScramCredentials v0 body (api 50).
///
/// Official Apache JSON (`apiKey: 50`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`, listeners `broker` and `controller`) and
/// kafka-protocol 0.18.0: this crate targets v0. Request: nullable
/// compact `Users` of `{Name compact, tagged}`, tagged. Null or empty
/// means describe all users. Response: `ThrottleTimeMs` INT32, top-level
/// `ErrorCode` INT16, compact nullable `ErrorMessage`, compact `Results`
/// of `{User, ErrorCode, ErrorMessage, CredentialInfos[] of
/// {Mechanism INT8, Iterations INT32, tagged}, tagged}`, tagged.
/// Measured: **41 is the top-level ErrorCode at bytes 4–5**, after
/// throttle. Not a first-result field (AlterUserScramCredentials puts
/// 41 after compact User at bytes 11–12). Fixture users only.
/// [`Self::error`] is Java
/// `DescribeUserScramCredentialsRequest.getErrorResponse`. ThrottleTimeMs
/// is JSON `0+` ([`Self::throttle_time_ms`]; [`Self::new`] /
/// [`Self::error`] fill `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeUserScramCredentialsResponse {
    /// DescribeUserScramCredentials `ThrottleTimeMs` (JSON `0+`). First
    /// field. JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Per-item results.
    pub results: Vec<DescribeUserScramCredentialsResult>,
}

impl DescribeUserScramCredentialsResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        error_message: Option<String>,
        results: Vec<DescribeUserScramCredentialsResult>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message,
            results,
        }
    }

    /// Java `DescribeUserScramCredentialsRequest.getErrorResponse`.
    ///
    /// Sets top-level `ErrorCode` and `nCopies` of
    /// [`DescribeUserScramCredentialsResult::error`]. Request user names
    /// are not copied (`User` stays empty). `ErrorMessage` is the JSON
    /// default (null); official Java also sets the English
    /// `Errors.message` string. Throttle is the JSON default (`0`) from
    /// [`Self::new`]; official Java also sets `throttleTimeMs` from the
    /// argument. [`encode_describe_user_scram_credentials_response`]
    /// writes `resp.throttle_time_ms`. Java NPEs when request `Users` is
    /// null; pass `n = 0` for empty Users.
    #[must_use]
    pub fn error(error_code: i16, n: usize) -> Self {
        Self::new(
            error_code,
            None,
            DescribeUserScramCredentialsResult::error_results(n, error_code),
        )
    }

    /// DescribeUserScramCredentials `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Per-user results.
    #[must_use]
    pub fn results(&self) -> &[DescribeUserScramCredentialsResult] {
        &self.results
    }

    /// Java `DescribeUserScramCredentialsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        true
    }

    /// Java `DescribeUserScramCredentialsResponse.errorCounts`.
    ///
    /// Counts per-user result error codes (including `NONE`). The
    /// top-level `errorCode` is not counted (Java `data.results()` only).
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for result in &self.results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// Encode a DescribeUserScramCredentials request.
pub fn encode_describe_user_scram_credentials_request(
    buf: &mut BytesMut,
    users: Option<&[String]>,
) -> crate::error::Result<()> {
    encode_describe_user_scram_credentials_ids(buf, users)
}

/// Encode DescribeUserScramCredentials from caller user names.
pub(crate) fn encode_describe_user_scram_credentials_ids<T: AsRef<str>>(
    buf: &mut BytesMut,
    users: Option<&[T]>,
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, users.map(<[_]>::len))?;
    if let Some(users) = users {
        for name in users {
            buf::put_compact_string(buf, Some(name.as_ref()))?;
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeUserScramCredentials request.
pub fn decode_describe_user_scram_credentials_request<B: Buf>(
    buf: &mut B,
) -> Result<Option<Vec<String>>> {
    let n = buf::get_array_len(buf, true)?;
    let users = match n {
        None => None,
        Some(n) => {
            let mut users = Vec::with_capacity(n);
            for _ in 0..n {
                let name = buf::get_compact_string(buf)?.unwrap_or_default();
                buf::skip_tagged_fields(buf)?;
                users.push(name);
            }
            Some(users)
        }
    };
    buf::skip_tagged_fields(buf)?;
    Ok(users)
}

/// Encode a DescribeUserScramCredentials response.
pub fn encode_describe_user_scram_credentials_response(
    buf: &mut BytesMut,
    resp: &DescribeUserScramCredentialsResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_compact_string(buf, resp.error_message.as_deref())?;
    buf::put_array_len(buf, true, Some(resp.results.len()))?;
    for r in &resp.results {
        buf::put_compact_string(buf, Some(&r.user))?;
        buf.put_i16(r.error_code);
        buf::put_compact_string(buf, r.error_message.as_deref())?;
        buf::put_array_len(buf, true, Some(r.credential_infos.len()))?;
        for c in &r.credential_infos {
            buf.put_i8(c.mechanism);
            buf.put_i32(c.iterations);
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeUserScramCredentials response.
pub fn decode_describe_user_scram_credentials_response<B: Buf>(
    buf: &mut B,
) -> Result<DescribeUserScramCredentialsResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let user = buf::get_compact_string(buf)?.unwrap_or_default();
        let user_error = buf::get_i16(buf)?;
        let user_message = buf::get_compact_string(buf)?;
        let cn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut credential_infos = Vec::with_capacity(cn);
        for _ in 0..cn {
            let mechanism = buf::get_i8(buf)?;
            let iterations = buf::get_i32(buf)?;
            buf::skip_tagged_fields(buf)?;
            credential_infos.push(ScramCredentialInfo {
                mechanism,
                iterations,
            });
        }
        buf::skip_tagged_fields(buf)?;
        results.push(DescribeUserScramCredentialsResult {
            user,
            error_code: user_error,
            error_message: user_message,
            credential_infos,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(DescribeUserScramCredentialsResponse {
        throttle_time_ms,
        error_code,
        error_message,
        results,
    })
}

#[cfg(test)]
mod tests;
