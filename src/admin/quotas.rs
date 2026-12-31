//! Client quotas.

use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_alter_client_quotas_response, decode_describe_client_quotas_response,
    encode_alter_client_quotas_request, encode_describe_client_quotas_request,
    ClientQuotaAlteration, ClientQuotaAlterationResult, ClientQuotaEntry, ClientQuotaFilter,
    ClientQuotaFilterComponent,
};
use crate::protocol::api_keys::{ALTER_CLIENT_QUOTAS, DESCRIBE_CLIENT_QUOTAS};
use bytes::BytesMut;
use std::time::{Duration, Instant};

impl Admin {
    /// Describe client quotas (DescribeClientQuotas api 48, KIP-219).
    ///
    /// Any broker can answer. See [`Self::describe_client_quotas_all`] for Java
    /// `ClientQuotaFilter.all()`, or [`Self::describe_client_quotas_with`] for
    /// [`ClientQuotaFilter::contains`] / [`ClientQuotaFilter::contains_only`].
    pub async fn describe_client_quotas(
        &mut self,
        components: &[ClientQuotaFilterComponent],
        strict: bool,
    ) -> Result<Vec<ClientQuotaEntry>> {
        let timeout = self.cfg.request_timeout;
        self.describe_client_quotas_timeout(components, strict, timeout)
            .await
    }

    /// [`Self::describe_client_quotas`] with its own deadline.
    pub async fn describe_client_quotas_timeout(
        &mut self,
        components: &[ClientQuotaFilterComponent],
        strict: bool,
        timeout: Duration,
    ) -> Result<Vec<ClientQuotaEntry>> {
        let version = self.describe_client_quotas_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeClientQuotas v0-1".into())
        })?;
        let mut payload = BytesMut::new();
        encode_describe_client_quotas_request(&mut payload, version, components, strict)?;
        let body = self
            .roundtrip_bootstrap(
                DESCRIBE_CLIENT_QUOTAS,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        let resp = decode_describe_client_quotas_response(&mut body.clone(), version)?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "DescribeClientQuotas"));
        }
        Ok(resp.entries.unwrap_or_default())
    }

    /// [`Self::describe_client_quotas`] with a Java `ClientQuotaFilter`.
    pub async fn describe_client_quotas_with(
        &mut self,
        filter: &ClientQuotaFilter,
    ) -> Result<Vec<ClientQuotaEntry>> {
        self.describe_client_quotas(filter.components(), filter.strict())
            .await
    }

    /// [`Self::describe_client_quotas_with`] with its own deadline.
    pub async fn describe_client_quotas_with_timeout(
        &mut self,
        filter: &ClientQuotaFilter,
        timeout: Duration,
    ) -> Result<Vec<ClientQuotaEntry>> {
        self.describe_client_quotas_timeout(filter.components(), filter.strict(), timeout)
            .await
    }

    /// Describe every client quota (Java `ClientQuotaFilter.all()`).
    ///
    /// Same wire as [`Self::describe_client_quotas_with`] with
    /// [`ClientQuotaFilter::all`].
    pub async fn describe_client_quotas_all(&mut self) -> Result<Vec<ClientQuotaEntry>> {
        self.describe_client_quotas_with(&ClientQuotaFilter::all())
            .await
    }

    /// [`Self::describe_client_quotas_all`] with its own deadline.
    pub async fn describe_client_quotas_all_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<ClientQuotaEntry>> {
        self.describe_client_quotas_with_timeout(&ClientQuotaFilter::all(), timeout)
            .await
    }

    /// Upsert or delete client quotas (AlterClientQuotas api 49).
    ///
    /// Sent to the controller.
    pub async fn alter_client_quotas(
        &mut self,
        entries: &[ClientQuotaAlteration],
        validate_only: bool,
    ) -> Result<Vec<ClientQuotaAlterationResult>> {
        let timeout = self.cfg.request_timeout;
        self.alter_client_quotas_timeout(entries, timeout, validate_only)
            .await
    }

    /// [`Self::alter_client_quotas`] with its own deadline.
    pub async fn alter_client_quotas_timeout(
        &mut self,
        entries: &[ClientQuotaAlteration],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<Vec<ClientQuotaAlterationResult>> {
        let version = self.alter_client_quotas_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AlterClientQuotas v0-1".into())
        })?;
        let deadline = Instant::now() + timeout;
        self.call_controller(
            (ALTER_CLIENT_QUOTAS, version),
            deadline,
            |buf| encode_alter_client_quotas_request(buf, version, entries, validate_only),
            |body| Ok(decode_alter_client_quotas_response(body, version)?.0),
            |results| {
                results
                    .iter()
                    .any(|r| r.error_code == error::NOT_CONTROLLER)
            },
        )
        .await
    }
}
