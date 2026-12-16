//! Run against a fresh loopback broker with neither a.b nor a_b in its catalog.
use partitionline::{Admin, NewTopic};
use std::net::SocketAddr;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::args().nth(1).ok_or("expected HOST:PORT")?;
    if !address.parse::<SocketAddr>()?.ip().is_loopback() {
        return Err("the probe creates topics and requires a local broker".into());
    }
    let mut admin = Admin::connect(address).await?;
    let topics = [NewTopic::new("a.b", 0, 1), NewTopic::new("a_b", 1, 1)];
    for (phase, validate) in [("dry_run", true), ("persist", false), ("retry", false)] {
        let results = admin.create_topics(&topics, 30_000, validate).await?;
        let [first, second] = results.as_slice() else {
            return Err("expected two CreateTopics results".into());
        };
        if first.name != topics[0].name || second.name != topics[1].name {
            return Err("CreateTopics results did not match the requested topics".into());
        }
        println!(
            r#"{{"phase":"{phase}","validate_only":{validate},"codes":{{"a.b":{},"a_b":{}}}}}"#,
            first.error_code, second.error_code
        );
    }
    admin.close().await?;
    Ok(())
}
