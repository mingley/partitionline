//! Discover the cluster and advertised broker endpoints without changing any topics.
//! Set KAFKA_BOOTSTRAP to a Kafka 2.8+ broker or the RF1 operator.

use partitionline::{Admin, Error};
use std::time::Duration;

#[tokio::main]
async fn main() -> partitionline::Result<()> {
    let bootstrap = std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:9092".into());
    let mut admin = Admin::connect(bootstrap).await?;
    let response = admin
        .describe_cluster_timeout(Duration::from_secs(10))
        .await;
    admin.close().await?;
    let cluster = response?;
    if cluster.error_code() != 0 {
        return Err(Error::broker(
            cluster.error_code(),
            cluster
                .error_message
                .as_deref()
                .unwrap_or("DescribeCluster"),
        ));
    }
    println!(
        "cluster={} controller={} brokers={}",
        cluster.cluster_id().unwrap_or("<unknown>"),
        cluster.controller_id(),
        cluster.brokers().len()
    );
    for node in cluster.brokers() {
        println!(
            "broker={} host={} port={}",
            node.id(),
            node.host(),
            node.port()
        );
    }
    Ok(())
}
