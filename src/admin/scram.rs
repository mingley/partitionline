//! SCRAM credentials.

use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_alter_user_scram_credentials_response, decode_describe_user_scram_credentials_response,
    encode_alter_user_scram_credentials_request, encode_describe_user_scram_credentials_ids,
    DescribeUserScramCredentialsResult, ScramCredentialDeletion, ScramCredentialInfo,
    ScramCredentialUpsertion, ScramMechanism,
};
use crate::protocol::api_keys::{ALTER_USER_SCRAM_CREDENTIALS, DESCRIBE_USER_SCRAM_CREDENTIALS};
use std::time::{Duration, Instant};

/// One SCRAM credential to remove for `Admin::alter_user_scram_credentials`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserScramCredentialDeletion {
    /// User name.
    pub name: String,
    /// `SCRAM_SHA_256` / [`crate::ScramMechanism::Sha256`], or SHA-512.
    pub mechanism: i8,
}

impl UserScramCredentialDeletion {
    /// Delete this user's credential for `mechanism`.
    #[must_use]
    pub fn new(name: impl Into<String>, mechanism: impl Into<i8>) -> Self {
        Self {
            name: name.into(),
            mechanism: mechanism.into(),
        }
    }

    /// Java `UserScramCredentialAlteration.user`.
    #[must_use]
    pub fn user(&self) -> &str {
        self.name.as_str()
    }

    /// Java `UserScramCredentialDeletion.mechanism`.
    #[must_use]
    pub fn mechanism(&self) -> ScramMechanism {
        ScramMechanism::from_id(self.mechanism)
    }
}

/// One SCRAM credential to insert or replace.
///
/// Callers supply dummy `salt` / `salted_password` bytes. This crate does
/// not hash a password or keep a credential store. `Debug` redacts those
/// fields.
#[derive(Clone, PartialEq, Eq)]
pub struct UserScramCredentialUpsertion {
    /// User name.
    pub name: String,
    /// `SCRAM_SHA_256` / [`crate::ScramMechanism::Sha256`], or SHA-512.
    pub mechanism: i8,
    /// PBKDF2 iteration count.
    pub iterations: i32,
    /// Salt bytes. Redacted in `Debug`.
    pub salt: Vec<u8>,
    /// Salted password bytes. Redacted in `Debug`.
    pub salted_password: Vec<u8>,
}

impl UserScramCredentialUpsertion {
    /// Insert or replace this user's SCRAM credential.
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        mechanism: impl Into<i8>,
        iterations: i32,
        salt: impl Into<Vec<u8>>,
        salted_password: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            name: name.into(),
            mechanism: mechanism.into(),
            iterations,
            salt: salt.into(),
            salted_password: salted_password.into(),
        }
    }

    /// Java `UserScramCredentialAlteration.user`.
    #[must_use]
    pub fn user(&self) -> &str {
        self.name.as_str()
    }

    /// Java `UserScramCredentialUpsertion.credentialInfo`.
    #[must_use]
    pub fn credential_info(&self) -> ScramCredentialInfo {
        ScramCredentialInfo::new(self.mechanism, self.iterations)
    }

    /// Java `UserScramCredentialUpsertion.salt`.
    #[must_use]
    pub fn salt(&self) -> &[u8] {
        &self.salt
    }
}

impl std::fmt::Debug for UserScramCredentialUpsertion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserScramCredentialUpsertion")
            .field("name", &self.name)
            .field("mechanism", &self.mechanism)
            .field("iterations", &self.iterations)
            .field("salt", &"<redacted>")
            .field("salted_password", &"<redacted>")
            .finish()
    }
}

/// Java `UserScramCredentialAlteration` for
/// [`Admin::alter_user_scram_credentials_with`].
///
/// Java `alterUserScramCredentials(List)` is a mixed list of
/// [`UserScramCredentialDeletion`] and [`UserScramCredentialUpsertion`].
/// The wire request still splits Deletions then Upsertions.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum UserScramCredentialAlteration {
    /// Java `UserScramCredentialDeletion`.
    Deletion(UserScramCredentialDeletion),
    /// Java `UserScramCredentialUpsertion`.
    Upsertion(UserScramCredentialUpsertion),
}

impl UserScramCredentialAlteration {
    /// Java `UserScramCredentialAlteration.user()`.
    #[must_use]
    pub fn user(&self) -> &str {
        match self {
            Self::Deletion(d) => d.name.as_str(),
            Self::Upsertion(u) => u.name.as_str(),
        }
    }
}

impl From<UserScramCredentialDeletion> for UserScramCredentialAlteration {
    fn from(deletion: UserScramCredentialDeletion) -> Self {
        Self::Deletion(deletion)
    }
}

impl From<UserScramCredentialUpsertion> for UserScramCredentialAlteration {
    fn from(upsertion: UserScramCredentialUpsertion) -> Self {
        Self::Upsertion(upsertion)
    }
}

/// Per-user result of AlterUserScramCredentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserScramCredentialResult {
    /// User name.
    pub user: String,
    /// Per-user error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl UserScramCredentialResult {
    /// User name.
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
}

fn scram_deletions(deletions: &[UserScramCredentialDeletion]) -> Vec<ScramCredentialDeletion> {
    deletions
        .iter()
        .map(|deletion| ScramCredentialDeletion {
            name: deletion.name.clone(),
            mechanism: deletion.mechanism,
        })
        .collect()
}

fn scram_upsertions(upsertions: &[UserScramCredentialUpsertion]) -> Vec<ScramCredentialUpsertion> {
    upsertions
        .iter()
        .map(|upsertion| ScramCredentialUpsertion {
            name: upsertion.name.clone(),
            mechanism: upsertion.mechanism,
            iterations: upsertion.iterations,
            salt: upsertion.salt.clone(),
            salted_password: upsertion.salted_password.clone(),
        })
        .collect()
}

impl Admin {
    /// Upsert or delete user SCRAM credentials (AlterUserScramCredentials api 51).
    ///
    /// Sent to the controller. Java `alterUserScramCredentials(List)` is
    /// [`Self::alter_user_scram_credentials_with`].
    pub async fn alter_user_scram_credentials(
        &mut self,
        deletions: &[UserScramCredentialDeletion],
        upsertions: &[UserScramCredentialUpsertion],
    ) -> Result<Vec<UserScramCredentialResult>> {
        let timeout = self.cfg.request_timeout;
        self.alter_user_scram_credentials_timeout(deletions, upsertions, timeout)
            .await
    }

    /// Java `alterUserScramCredentials(List)` of [`UserScramCredentialAlteration`].
    ///
    /// The wire request still splits Deletions then Upsertions.
    pub async fn alter_user_scram_credentials_with<A>(
        &mut self,
        alterations: impl IntoIterator<Item = A>,
    ) -> Result<Vec<UserScramCredentialResult>>
    where
        A: Into<UserScramCredentialAlteration>,
    {
        let timeout = self.cfg.request_timeout;
        self.alter_user_scram_credentials_with_timeout(alterations, timeout)
            .await
    }

    /// [`Self::alter_user_scram_credentials_with`] with its own deadline.
    pub async fn alter_user_scram_credentials_with_timeout<A>(
        &mut self,
        alterations: impl IntoIterator<Item = A>,
        timeout: Duration,
    ) -> Result<Vec<UserScramCredentialResult>>
    where
        A: Into<UserScramCredentialAlteration>,
    {
        let mut deletions = Vec::new();
        let mut upsertions = Vec::new();
        for item in alterations {
            match item.into() {
                UserScramCredentialAlteration::Deletion(d) => deletions.push(d),
                UserScramCredentialAlteration::Upsertion(u) => upsertions.push(u),
            }
        }
        self.alter_user_scram_credentials_timeout(&deletions, &upsertions, timeout)
            .await
    }

    /// [`Self::alter_user_scram_credentials`] with its own deadline.
    pub async fn alter_user_scram_credentials_timeout(
        &mut self,
        deletions: &[UserScramCredentialDeletion],
        upsertions: &[UserScramCredentialUpsertion],
        timeout: Duration,
    ) -> Result<Vec<UserScramCredentialResult>> {
        let deletions = scram_deletions(deletions);
        let upsertions = scram_upsertions(upsertions);
        let version = self.alter_user_scram_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AlterUserScramCredentials".into())
        })?;
        let deadline = Instant::now() + timeout;
        let results = self
            .call_controller(
                (ALTER_USER_SCRAM_CREDENTIALS, version),
                deadline,
                |buf| encode_alter_user_scram_credentials_request(buf, &deletions, &upsertions),
                |body| Ok(decode_alter_user_scram_credentials_response(body)?.0),
                |results| {
                    results
                        .iter()
                        .any(|r| r.error_code == error::NOT_CONTROLLER)
                },
            )
            .await?;
        Ok(results
            .into_iter()
            .map(|r| UserScramCredentialResult {
                user: r.user,
                error_code: r.error_code,
                error_message: r.error_message,
            })
            .collect())
    }

    /// Describe user SCRAM credentials (DescribeUserScramCredentials api 50).
    ///
    /// Sent to the controller. Empty `users` sends a null Users array (Java
    /// `describeUserScramCredentials()` / empty list) and describes every user.
    pub async fn describe_user_scram_credentials(
        &mut self,
        users: &[&str],
    ) -> Result<Vec<DescribeUserScramCredentialsResult>> {
        let timeout = self.cfg.request_timeout;
        self.describe_user_scram_credentials_timeout(users, timeout)
            .await
    }

    /// [`Self::describe_user_scram_credentials`] with its own deadline.
    pub async fn describe_user_scram_credentials_timeout(
        &mut self,
        users: &[&str],
        timeout: Duration,
    ) -> Result<Vec<DescribeUserScramCredentialsResult>> {
        let users_wire = if users.is_empty() { None } else { Some(users) };
        let version = self.describe_user_scram_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeUserScramCredentials".into())
        })?;
        let deadline = Instant::now() + timeout;
        let resp = self
            .call_controller(
                (DESCRIBE_USER_SCRAM_CREDENTIALS, version),
                deadline,
                |buf| encode_describe_user_scram_credentials_ids(buf, users_wire),
                decode_describe_user_scram_credentials_response,
                |resp| resp.error_code == error::NOT_CONTROLLER,
            )
            .await?;
        if resp.error_code != 0 {
            return Err(Error::broker(
                resp.error_code,
                "DescribeUserScramCredentials",
            ));
        }
        Ok(resp.results)
    }

    /// Describe every user's SCRAM credentials (Java
    /// `Admin.describeUserScramCredentials()`).
    ///
    /// Same wire as [`Self::describe_user_scram_credentials`] with an
    /// empty user list (Users null).
    pub async fn describe_user_scram_credentials_all(
        &mut self,
    ) -> Result<Vec<DescribeUserScramCredentialsResult>> {
        let timeout = self.cfg.request_timeout;
        self.describe_user_scram_credentials_all_timeout(timeout)
            .await
    }

    /// [`Self::describe_user_scram_credentials_all`] with its own deadline.
    pub async fn describe_user_scram_credentials_all_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<DescribeUserScramCredentialsResult>> {
        self.describe_user_scram_credentials_timeout(&[], timeout)
            .await
    }
}

#[cfg(test)]
mod tests;
