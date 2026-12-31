//! Access control lists.

use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::acl::{
    decode_create_acls_response, decode_delete_acls_filter_results, decode_describe_acls_response,
    encode_create_acls_request, encode_delete_acls_request, encode_describe_acls_request,
    AclBinding, AclBindingFilter, AclCreationResult, DeletedAclsFilterResult,
};
use crate::protocol::api_keys::{CREATE_ACLS, DELETE_ACLS, DESCRIBE_ACLS};
use bytes::BytesMut;
use std::time::{Duration, Instant};

impl Admin {
    /// Create ACL bindings (`CreateAcls`).
    ///
    /// v3 is the same layout (user resource type). Java `ResourcePattern` /
    /// `AccessControlEntry` constructors reject ANY resource type, ANY/MATCH
    /// pattern type, and ANY operation / permission. Sent to the controller.
    /// Returns one [`AclCreationResult`] per request binding (Java
    /// `CreateAclsResult`; request bindings are not copied into the result).
    pub async fn create_acls(&mut self, acls: &[AclBinding]) -> Result<Vec<AclCreationResult>> {
        let timeout = self.cfg.request_timeout;
        self.create_acls_timeout(acls, timeout).await
    }

    /// [`Self::create_acls`] with its own deadline.
    pub async fn create_acls_timeout(
        &mut self,
        acls: &[AclBinding],
        timeout: Duration,
    ) -> Result<Vec<AclCreationResult>> {
        let version = self
            .create_acls_version
            .ok_or_else(|| Error::Unsupported("broker does not support CreateAcls v0-3".into()))?;
        let deadline = Instant::now() + timeout;
        self.call_controller(
            (CREATE_ACLS, version),
            deadline,
            |buf| encode_create_acls_request(buf, version, acls),
            |body| Ok(decode_create_acls_response(body, version)?.0),
            |results| {
                results
                    .iter()
                    .any(|r| r.error_code == error::NOT_CONTROLLER)
            },
        )
        .await
    }

    /// Describe ACL bindings (`DescribeAcls`) matching `resource_type`.
    ///
    /// Operation and Permission are ANY (Java `AccessControlEntryFilter.ANY`).
    ///
    /// `resource_type` is [`crate::AclResourceType`] or a protocol `i8`
    /// (`ACL_RESOURCE_TOPIC`, …). For principal / host / name / operation filters,
    /// use [`Self::describe_acls_with`].
    pub async fn describe_acls(&mut self, resource_type: impl Into<i8>) -> Result<Vec<AclBinding>> {
        self.describe_acls_with(&AclBindingFilter::resource_type(resource_type))
            .await
    }

    /// [`Self::describe_acls`] with its own deadline.
    pub async fn describe_acls_timeout(
        &mut self,
        resource_type: impl Into<i8>,
        timeout: Duration,
    ) -> Result<Vec<AclBinding>> {
        self.describe_acls_with_timeout(&AclBindingFilter::resource_type(resource_type), timeout)
            .await
    }

    /// [`Self::describe_acls`] with a Java `AclBindingFilter`.
    pub async fn describe_acls_with(
        &mut self,
        filter: &AclBindingFilter,
    ) -> Result<Vec<AclBinding>> {
        let timeout = self.cfg.request_timeout;
        self.describe_acls_with_timeout(filter, timeout).await
    }

    /// [`Self::describe_acls_with`] with its own deadline.
    pub async fn describe_acls_with_timeout(
        &mut self,
        filter: &AclBindingFilter,
        timeout: Duration,
    ) -> Result<Vec<AclBinding>> {
        let version = self.describe_acls_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeAcls v0-3".into())
        })?;
        let body = self
            .roundtrip_bootstrap(
                DESCRIBE_ACLS,
                version,
                |buf| encode_describe_acls_request(buf, version, filter),
                timeout,
            )
            .await?;
        let (acls, ..) = decode_describe_acls_response(&mut body.clone(), version)?;
        Ok(acls)
    }

    /// Describe every ACL (Java `describeAcls(AclBindingFilter.ANY)`).
    ///
    /// Same wire as [`Self::describe_acls_with`] with [`AclBindingFilter::any`].
    pub async fn describe_acls_any(&mut self) -> Result<Vec<AclBinding>> {
        self.describe_acls_with(&AclBindingFilter::any()).await
    }

    /// [`Self::describe_acls_any`] with its own deadline.
    pub async fn describe_acls_any_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<AclBinding>> {
        self.describe_acls_with_timeout(&AclBindingFilter::any(), timeout)
            .await
    }

    /// Delete ACL bindings (`DeleteAcls`) matching `resource_type`.
    ///
    /// Operation and Permission are ANY (Java `AccessControlEntryFilter.ANY`).
    ///
    /// `resource_type` is [`crate::AclResourceType`] or a protocol `i8`. Returns
    /// the first filter's error code. For principal / host / name filters or
    /// Filters of N, use [`Self::delete_acls_with`].
    pub async fn delete_acls(&mut self, resource_type: impl Into<i8>) -> Result<i16> {
        let results = self
            .delete_acls_with(&[AclBindingFilter::resource_type(resource_type)])
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::delete_acls`] with its own deadline.
    pub async fn delete_acls_timeout(
        &mut self,
        resource_type: impl Into<i8>,
        timeout: Duration,
    ) -> Result<i16> {
        let results = self
            .delete_acls_with_timeout(&[AclBindingFilter::resource_type(resource_type)], timeout)
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::delete_acls`] with Java `deleteAcls(Collection)` Filters of N.
    ///
    /// Empty `filters` is a no-op.
    pub async fn delete_acls_with(
        &mut self,
        filters: &[AclBindingFilter],
    ) -> Result<Vec<DeletedAclsFilterResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_acls_with_timeout(filters, timeout).await
    }

    /// [`Self::delete_acls_with`] with its own deadline.
    ///
    /// Empty `filters` is a no-op.
    pub async fn delete_acls_with_timeout(
        &mut self,
        filters: &[AclBindingFilter],
        timeout: Duration,
    ) -> Result<Vec<DeletedAclsFilterResult>> {
        if filters.is_empty() {
            return Ok(Vec::new());
        }
        let version = self
            .delete_acls_version
            .ok_or_else(|| Error::Unsupported("broker does not support DeleteAcls v0-3".into()))?;
        let mut encoded = BytesMut::new();
        encode_delete_acls_request(&mut encoded, version, filters)?;
        let body = self
            .roundtrip_bootstrap(
                DELETE_ACLS,
                version,
                |buf| {
                    buf.extend_from_slice(&encoded);
                    Ok(())
                },
                timeout,
            )
            .await?;
        let (results, ..) = decode_delete_acls_filter_results(&mut body.clone(), version)?;
        Ok(results)
    }
}
