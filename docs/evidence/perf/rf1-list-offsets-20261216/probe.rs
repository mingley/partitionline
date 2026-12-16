use partitionline::{Admin, EARLIEST_TIMESTAMP, LATEST_TIMESTAMP};
use std::error::Error;

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, address, topic] = &args[..] else {
        return Err("usage: offsets-020 ADDRESS TOPIC".into());
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let mut admin = Admin::connect(address.clone()).await?;
        let listed = admin
            .list_offsets([
                ((topic.as_str(), 0), EARLIEST_TIMESTAMP),
                ((topic.as_str(), 0), LATEST_TIMESTAMP),
            ])
            .await;
        let close = admin.close().await;
        let listed = listed?;
        close?;
        let offsets: Vec<_> = listed.iter().map(|(_, item)| item.offset).collect();
        if offsets != [0, 6]
            || !listed
                .iter()
                .all(|(tp, _)| tp.topic == *topic && tp.partition == 0)
        {
            return Err(format!("expected {topic}-0 offsets [0, 6], got {listed:?}").into());
        }
        println!("{offsets:?}");
        Ok(())
    })
}
