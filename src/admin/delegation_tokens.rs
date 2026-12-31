//! Delegation tokens.

use super::Admin;
use crate::error::{Error, Result};
use crate::protocol::admin::{
    decode_create_delegation_token_response, decode_describe_delegation_token_response,
    decode_expire_delegation_token_response, decode_renew_delegation_token_response,
    encode_create_delegation_token_request, encode_describe_delegation_token_request,
    encode_expire_delegation_token_hmac, encode_expire_delegation_token_request,
    encode_renew_delegation_token_hmac, encode_renew_delegation_token_request,
    CreateDelegationTokenRequest, CreateDelegationTokenResponse, DescribeDelegationTokenRequest,
    DescribeDelegationTokenResponse, ExpireDelegationTokenRequest, ExpireDelegationTokenResponse,
    RenewDelegationTokenRequest, RenewDelegationTokenResponse,
};
use crate::protocol::api_keys::{
    CREATE_DELEGATION_TOKEN, DESCRIBE_DELEGATION_TOKEN, EXPIRE_DELEGATION_TOKEN,
    RENEW_DELEGATION_TOKEN,
};
use bytes::BytesMut;
use std::time::Duration;

impl Admin {
    /// Create a delegation token (CreateDelegationToken api 38, KIP-48 / KIP-373;
    /// v1–v3, classic at v1, flexible from v2, owner / requester principals v3).
    ///
    /// Any broker can answer. This crate speaks 1–3. v0 and v4+ are not spoken.
    pub async fn create_delegation_token(
        &mut self,
        req: CreateDelegationTokenRequest,
    ) -> Result<CreateDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.create_delegation_token_timeout(req, timeout).await
    }

    /// [`Self::create_delegation_token`] with its own deadline.
    pub async fn create_delegation_token_timeout(
        &mut self,
        req: CreateDelegationTokenRequest,
        timeout: Duration,
    ) -> Result<CreateDelegationTokenResponse> {
        let version = self.create_delegation_token_version.ok_or_else(|| {
            Error::Unsupported("broker does not support CreateDelegationToken".into())
        })?;
        let mut payload = BytesMut::new();
        encode_create_delegation_token_request(&mut payload, version, &req)?;
        let body = self
            .roundtrip_bootstrap(
                CREATE_DELEGATION_TOKEN,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        decode_create_delegation_token_response(&mut body.clone(), version)
    }

    /// Create a delegation token with default options (Java
    /// `Admin.createDelegationToken()`).
    ///
    /// Same wire as [`Self::create_delegation_token`] with
    /// [`CreateDelegationTokenRequest::default`] (request principal,
    /// empty renewers, `max_lifetime_ms = -1`).
    pub async fn create_delegation_token_default(
        &mut self,
    ) -> Result<CreateDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.create_delegation_token_default_timeout(timeout).await
    }

    /// [`Self::create_delegation_token_default`] with its own deadline.
    pub async fn create_delegation_token_default_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<CreateDelegationTokenResponse> {
        self.create_delegation_token_timeout(CreateDelegationTokenRequest::default(), timeout)
            .await
    }

    /// Renew a delegation token (RenewDelegationToken api 39, KIP-48 / KIP-373;
    /// v1–v2, classic at v1, flexible from v2).
    ///
    /// Any broker can answer. This crate speaks 1–2. v0 and v3+ are not spoken.
    /// Same fields on v1 and v2. Do not copy CreateDelegationToken just because it
    /// is the previous slice.
    pub async fn renew_delegation_token(
        &mut self,
        req: RenewDelegationTokenRequest,
    ) -> Result<RenewDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.renew_delegation_token_timeout(req, timeout).await
    }

    /// [`Self::renew_delegation_token`] with its own deadline.
    pub async fn renew_delegation_token_timeout(
        &mut self,
        req: RenewDelegationTokenRequest,
        timeout: Duration,
    ) -> Result<RenewDelegationTokenResponse> {
        let version = self.renew_delegation_token_version.ok_or_else(|| {
            Error::Unsupported("broker does not support RenewDelegationToken".into())
        })?;
        let body = self
            .roundtrip_bootstrap(
                RENEW_DELEGATION_TOKEN,
                version,
                |buf| encode_renew_delegation_token_request(buf, version, &req),
                timeout,
            )
            .await?;
        decode_renew_delegation_token_response(&mut body.clone(), version)
    }

    /// Renew a delegation token by HMAC (Java
    /// `Admin.renewDelegationToken(byte[])`).
    ///
    /// `renew_period_ms` is `-1` (Java `RenewDelegationTokenOptions`
    /// default: broker default period).
    pub async fn renew_delegation_token_hmac(
        &mut self,
        hmac: impl AsRef<[u8]>,
    ) -> Result<RenewDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.renew_delegation_token_hmac_timeout(hmac, timeout)
            .await
    }

    /// [`Self::renew_delegation_token_hmac`] with its own deadline.
    pub async fn renew_delegation_token_hmac_timeout(
        &mut self,
        hmac: impl AsRef<[u8]>,
        timeout: Duration,
    ) -> Result<RenewDelegationTokenResponse> {
        let version = self.renew_delegation_token_version.ok_or_else(|| {
            Error::Unsupported("broker does not support RenewDelegationToken".into())
        })?;
        let hmac = hmac.as_ref();
        let body = self
            .roundtrip_bootstrap(
                RENEW_DELEGATION_TOKEN,
                version,
                |buf| encode_renew_delegation_token_hmac(buf, version, hmac, -1),
                timeout,
            )
            .await?;
        decode_renew_delegation_token_response(&mut body.clone(), version)
    }

    /// Expire a delegation token (ExpireDelegationToken api 40, KIP-48 / KIP-373;
    /// v1–v2, classic at v1, flexible from v2).
    ///
    /// Any broker can answer. This crate speaks 1–2. v0 and v3+ are not spoken.
    /// Same fields on v1 and v2. Do not copy RenewDelegationToken just because it
    /// is the previous slice.
    pub async fn expire_delegation_token(
        &mut self,
        req: ExpireDelegationTokenRequest,
    ) -> Result<ExpireDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.expire_delegation_token_timeout(req, timeout).await
    }

    /// [`Self::expire_delegation_token`] with its own deadline.
    pub async fn expire_delegation_token_timeout(
        &mut self,
        req: ExpireDelegationTokenRequest,
        timeout: Duration,
    ) -> Result<ExpireDelegationTokenResponse> {
        let version = self.expire_delegation_token_version.ok_or_else(|| {
            Error::Unsupported("broker does not support ExpireDelegationToken".into())
        })?;
        let body = self
            .roundtrip_bootstrap(
                EXPIRE_DELEGATION_TOKEN,
                version,
                |buf| encode_expire_delegation_token_request(buf, version, &req),
                timeout,
            )
            .await?;
        decode_expire_delegation_token_response(&mut body.clone(), version)
    }

    /// Expire a delegation token by HMAC (Java
    /// `Admin.expireDelegationToken(byte[])`).
    ///
    /// `expiry_time_period_ms` is `-1` (Java default: expire immediately).
    pub async fn expire_delegation_token_hmac(
        &mut self,
        hmac: impl AsRef<[u8]>,
    ) -> Result<ExpireDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.expire_delegation_token_hmac_timeout(hmac, timeout)
            .await
    }

    /// [`Self::expire_delegation_token_hmac`] with its own deadline.
    pub async fn expire_delegation_token_hmac_timeout(
        &mut self,
        hmac: impl AsRef<[u8]>,
        timeout: Duration,
    ) -> Result<ExpireDelegationTokenResponse> {
        let version = self.expire_delegation_token_version.ok_or_else(|| {
            Error::Unsupported("broker does not support ExpireDelegationToken".into())
        })?;
        let hmac = hmac.as_ref();
        let body = self
            .roundtrip_bootstrap(
                EXPIRE_DELEGATION_TOKEN,
                version,
                |buf| encode_expire_delegation_token_hmac(buf, version, hmac, -1),
                timeout,
            )
            .await?;
        decode_expire_delegation_token_response(&mut body.clone(), version)
    }

    /// Describe delegation tokens (DescribeDelegationToken api 41, KIP-48 /
    /// KIP-373; v1–v3, classic at v1, flexible from v2, TokenRequester v3).
    ///
    /// Any broker can answer. `NOT_CONTROLLER` (41) is not listed. apiKey 41 is not
    /// error code 41 and is not a hop. This crate speaks 1–3. v0 and v4+ are not
    /// spoken. Request Owners is the same on v1–v3. Do not copy
    /// ExpireDelegationToken just because it is the previous slice.
    pub async fn describe_delegation_token(
        &mut self,
        req: DescribeDelegationTokenRequest,
    ) -> Result<DescribeDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.describe_delegation_token_timeout(req, timeout).await
    }

    /// [`Self::describe_delegation_token`] with its own deadline.
    pub async fn describe_delegation_token_timeout(
        &mut self,
        req: DescribeDelegationTokenRequest,
        timeout: Duration,
    ) -> Result<DescribeDelegationTokenResponse> {
        let version = self.describe_delegation_token_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeDelegationToken".into())
        })?;
        let mut payload = BytesMut::new();
        encode_describe_delegation_token_request(&mut payload, version, &req)?;
        let body = self
            .roundtrip_bootstrap(
                DESCRIBE_DELEGATION_TOKEN,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        decode_describe_delegation_token_response(&mut body.clone(), version)
    }

    /// Describe visible delegation tokens (Java
    /// `Admin.describeDelegationToken()`).
    ///
    /// Same wire as [`Self::describe_delegation_token`] with owners
    /// `None` (Java `DescribeDelegationTokenOptions` default).
    pub async fn describe_delegation_tokens(&mut self) -> Result<DescribeDelegationTokenResponse> {
        let timeout = self.cfg.request_timeout;
        self.describe_delegation_tokens_timeout(timeout).await
    }

    /// [`Self::describe_delegation_tokens`] with its own deadline.
    pub async fn describe_delegation_tokens_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<DescribeDelegationTokenResponse> {
        self.describe_delegation_token_timeout(DescribeDelegationTokenRequest::default(), timeout)
            .await
    }
}

#[cfg(test)]
mod tests;
