//! Describe the cluster and unregister brokers.

use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_describe_cluster_response, decode_unregister_broker_response,
    encode_describe_cluster_request, encode_unregister_broker_request, ClusterDescription,
    ENDPOINT_TYPE_BROKERS,
};
use crate::protocol::api_keys::{DESCRIBE_CLUSTER, UNREGISTER_BROKER};
use std::time::{Duration, Instant};

impl Admin {
    /// Unregister a broker (UnregisterBroker api 64, KIP-500).
    ///
    /// Sent to the controller.
    pub async fn unregister_broker(&mut self, broker_id: i32) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.unregister_broker_timeout(broker_id, timeout).await
    }

    /// [`Self::unregister_broker`] with its own deadline.
    pub async fn unregister_broker_timeout(
        &mut self,
        broker_id: i32,
        timeout: Duration,
    ) -> Result<()> {
        let version = self
            .unregister_broker_version
            .ok_or_else(|| Error::Unsupported("broker does not support UnregisterBroker".into()))?;
        let deadline = Instant::now() + timeout;
        let resp = self
            .call_controller(
                (UNREGISTER_BROKER, version),
                deadline,
                |buf| encode_unregister_broker_request(buf, broker_id),
                decode_unregister_broker_response,
                |resp| resp.error_code == error::NOT_CONTROLLER,
            )
            .await?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "UnregisterBroker"));
        }
        Ok(())
    }

    /// Brokers, controller, and cluster id (`DescribeCluster`).
    ///
    /// v1 EndpointType is brokers (KIP-919). See [`Self::describe_cluster_with`]
    /// for Java `DescribeClusterOptions`.
    pub async fn describe_cluster(&mut self) -> Result<ClusterDescription> {
        self.describe_cluster_with(false, ENDPOINT_TYPE_BROKERS, false)
            .await
    }

    /// [`Self::describe_cluster`] with its own deadline.
    pub async fn describe_cluster_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<ClusterDescription> {
        self.describe_cluster_with_timeout(false, ENDPOINT_TYPE_BROKERS, false, timeout)
            .await
    }

    /// DescribeCluster with authorized operations, endpoint type, and fenced
    /// brokers (Java `describeCluster` plus `DescribeClusterOptions`).
    ///
    /// `endpoint_type` is [`EndpointType`](crate::admin::EndpointType) or a protocol `i8` (`1` brokers, `2`
    /// controllers). v0 omits both even when set.
    pub async fn describe_cluster_with(
        &mut self,
        include_authorized_operations: bool,
        endpoint_type: impl Into<i8>,
        include_fenced_brokers: bool,
    ) -> Result<ClusterDescription> {
        let timeout = self.cfg.request_timeout;
        self.describe_cluster_with_timeout(
            include_authorized_operations,
            endpoint_type,
            include_fenced_brokers,
            timeout,
        )
        .await
    }

    /// [`Self::describe_cluster_with`] with its own deadline.
    pub async fn describe_cluster_with_timeout(
        &mut self,
        include_authorized_operations: bool,
        endpoint_type: impl Into<i8>,
        include_fenced_brokers: bool,
        timeout: Duration,
    ) -> Result<ClusterDescription> {
        let endpoint_type = endpoint_type.into();
        let version = self.describe_cluster_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeCluster v0-2".into())
        })?;
        let body = self
            .roundtrip_bootstrap(
                DESCRIBE_CLUSTER,
                version,
                |buf| {
                    encode_describe_cluster_request(
                        buf,
                        version,
                        include_authorized_operations,
                        endpoint_type,
                        include_fenced_brokers,
                    )
                },
                timeout,
            )
            .await?;
        decode_describe_cluster_response(&mut body.clone(), version)
    }
}
