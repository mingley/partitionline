//! Private public-API recording probe, with a modified mock that captures JoinGroup bodies.
#[path = "../join_fixture.rs"]
mod common;
use partitionline::{ConsumerConfig,ConsumerGroup};
use partitionline::protocol::api_keys::JOIN_GROUP;
use partitionline::protocol::group::{decode_join_group_request_protocols, ConsumerProtocol, ConsumerProtocolSubscription};
use bytes::Buf;

#[tokio::test]
async fn public_join_and_repeat() {
    let version:i16=std::env::var("VERSION").unwrap().parse().unwrap();
    let count:usize=std::env::var("N").unwrap().parse().unwrap();
    let parts:i32=std::env::var("P").unwrap().parse().unwrap();
    let rounds:i32=std::env::var("REJOIN").unwrap().parse().unwrap();
    let names=&["range","roundrobin","cooperative-sticky"][..count];
    let mock=common::Mock::start().await;
    mock.set_api_max(JOIN_GROUP, version);
    mock.set_topic_partitions("t",parts);
    let cfg=ConsumerConfig::bootstrap([mock.addr.clone()]).max_wait_ms(10).rack("dc1");
    let mut group=ConsumerGroup::join_with_assignors(cfg,"probe","t",names.iter().copied()).await.unwrap();
    let initial=mock.join_group_calls();
    assert_eq!(initial, if version >= 4 { 2 } else { 1 });
    assert_eq!(group.generation_id(),1);
    assert_eq!(group.assignment().len(),parts as usize);
    for generation in 1..=rounds {
        group.enforce_rebalance();
        let rows=group.poll().await.unwrap();
        assert_eq!(rows.len(),0);
        assert_eq!(group.generation_id(),generation+1);
        assert_eq!(group.assignment().len(),parts as usize);
        assert_eq!(mock.last_join_protocols_n(),Some(count));
    }
    group.leave().await.unwrap();
    let wire=std::fs::read(std::env::var_os("JOIN_WIRE").unwrap()).unwrap();
    let mut bytes=wire.as_slice();
    for round in 0..(initial as i32+rounds) {
        assert_eq!(bytes.get_i16(),version);
        let n=bytes.get_u32() as usize;
        let mut frame=&bytes[..n];
        let (gid,_,_,entries,..)=decode_join_group_request_protocols(&mut frame,version).unwrap();
        assert_eq!(gid,"probe");
        assert_eq!(entries.len(),count);
        assert!(frame.is_empty());
        let gen=if round < initial as i32 { -1 } else { round - initial as i32 + 1 };
        let expected=ConsumerProtocol::serialize_subscription(&ConsumerProtocolSubscription{
            topics: vec!["t".into()],
            owned_partitions: if gen==-1 { vec![] } else { (0..parts).map(|p|("t".into(),p)).collect() },
            generation_id: gen,
            rack_id: Some("dc1".into()),
        }).unwrap();
        for (entry,&name) in entries.iter().zip(names) {
            assert_eq!(entry.name,name);
            assert_eq!(entry.metadata,expected);
        }
        println!("join {round} generation {gen} requests {count} bytes {} body {n}",expected.len());
        bytes.advance(n);
    }
    assert!(bytes.is_empty());
}
