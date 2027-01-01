use super::super::batch::RecordBatch;
use super::super::compression::Compression;
use super::super::decode::decode_record_batch;
use super::super::encode::encode_record_batch;
use super::super::record::Record;
use super::*;
use bytes::{Bytes, BytesMut};

#[test]
fn timestamp_type_matches_java() {
    assert_eq!(TimestampType::NoTimestampType.id(), -1);
    assert_eq!(TimestampType::CreateTime.id(), 0);
    assert_eq!(TimestampType::LogAppendTime.id(), 1);
    assert_eq!(TimestampType::CreateTime.as_str(), "CreateTime");
    assert_eq!(TimestampType::LogAppendTime.as_str(), "LogAppendTime");
    assert_eq!(TimestampType::NoTimestampType.as_str(), "NoTimestampType");
    assert_eq!(TimestampType::CreateTime.to_string(), "CreateTime");
    assert_eq!(Compression::None.to_string(), "none");
    assert_eq!(Compression::Gzip.to_string(), "gzip");
    assert_eq!(Compression::Snappy.to_string(), "snappy");
    assert_eq!(Compression::Lz4.to_string(), "lz4");
    assert_eq!(Compression::None.id(), 0);
    assert_eq!(Compression::Gzip.id(), 1);
    assert_eq!(Compression::Snappy.id(), 2);
    assert_eq!(Compression::Lz4.id(), 3);
    assert_eq!(Compression::from_id(0), Some(Compression::None));
    assert_eq!(Compression::from_id(1), Some(Compression::Gzip));
    assert_eq!(Compression::from_id(2), Some(Compression::Snappy));
    assert_eq!(Compression::from_id(3), Some(Compression::Lz4));
    #[cfg(not(feature = "zstd"))]
    assert!(Compression::from_id(4).is_none());
    #[cfg(feature = "zstd")]
    assert_eq!(Compression::from_id(4), Some(Compression::Zstd));
    assert!(Compression::from_id(-1).is_none());
    assert_eq!(TimestampType::from_id(0), Some(TimestampType::CreateTime));
    assert_eq!(
        TimestampType::from_id(1),
        Some(TimestampType::LogAppendTime)
    );
    assert_eq!(
        TimestampType::from_id(-1),
        Some(TimestampType::NoTimestampType)
    );
    assert!(TimestampType::from_id(2).is_none());
    assert_eq!(
        TimestampType::from_name("LogAppendTime").unwrap(),
        TimestampType::LogAppendTime
    );
    let unknown = TimestampType::from_name("bogus").unwrap_err();
    assert!(
        unknown.to_string().contains("Invalid timestamp type bogus"),
        "{unknown}"
    );
    let unknown_codec = Compression::from_name("bogus").unwrap_err();
    assert!(
        unknown_codec
            .to_string()
            .contains("Unknown compression name: bogus"),
        "{unknown_codec}"
    );
    assert_eq!(Compression::from_name("gzip").unwrap(), Compression::Gzip);
    assert_eq!(Compression::from_name("").unwrap(), Compression::None);
    assert_eq!(
        Compression::Gzip.default_level().unwrap(),
        Compression::GZIP_DEFAULT_LEVEL
    );
    assert_eq!(
        Compression::Gzip.min_level().unwrap(),
        Compression::GZIP_MIN_LEVEL
    );
    assert_eq!(
        Compression::Gzip.max_level().unwrap(),
        Compression::GZIP_MAX_LEVEL
    );
    assert_eq!(Compression::GZIP_DEFAULT_LEVEL, -1);
    assert_eq!(Compression::GZIP_MIN_LEVEL, 1);
    assert_eq!(Compression::GZIP_MAX_LEVEL, 9);
    assert_eq!(
        Compression::Lz4.default_level().unwrap(),
        Compression::LZ4_DEFAULT_LEVEL
    );
    assert_eq!(
        Compression::Lz4.min_level().unwrap(),
        Compression::LZ4_MIN_LEVEL
    );
    assert_eq!(
        Compression::Lz4.max_level().unwrap(),
        Compression::LZ4_MAX_LEVEL
    );
    assert_eq!(Compression::LZ4_DEFAULT_LEVEL, 9);
    assert_eq!(Compression::LZ4_MIN_LEVEL, 1);
    assert_eq!(Compression::LZ4_MAX_LEVEL, 17);
    let none_lvl = Compression::None.default_level().unwrap_err();
    assert!(
        matches!(none_lvl, crate::error::Error::Unsupported(_)),
        "{none_lvl}"
    );
    assert!(
        none_lvl
            .to_string()
            .contains("Compression levels are not defined for this compression type: none"),
        "{none_lvl}"
    );
    let snappy_lvl = Compression::Snappy.min_level().unwrap_err();
    assert!(
        snappy_lvl
            .to_string()
            .contains("Compression levels are not defined for this compression type: snappy"),
        "{snappy_lvl}"
    );
    assert_eq!(TimestampType::from_attributes(0), TimestampType::CreateTime);
    assert_eq!(
        TimestampType::from_attributes(ATTR_TIMESTAMP_TYPE),
        TimestampType::LogAppendTime
    );
    assert_eq!(
        TimestampType::from_attributes(ATTR_TIMESTAMP_TYPE | Compression::Gzip as i16),
        TimestampType::LogAppendTime
    );
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"ts")),
        headers: vec![],
    };
    let create = RecordBatch::from_records(vec![rec.clone()]);
    assert_eq!(create.timestamp_type(), TimestampType::CreateTime);
    let append = create
        .clone()
        .with_timestamp_type(TimestampType::LogAppendTime);
    assert_eq!(append.timestamp_type(), TimestampType::LogAppendTime);
    assert_eq!(append.attributes & ATTR_TIMESTAMP_TYPE, ATTR_TIMESTAMP_TYPE);
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &append).unwrap();
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert_eq!(decoded.timestamp_type(), TimestampType::LogAppendTime);
    let cleared = append.with_timestamp_type(TimestampType::NoTimestampType);
    assert_eq!(cleared.timestamp_type(), TimestampType::CreateTime);
    assert_eq!(TimestampType::LogAppendTime.to_string(), "LogAppendTime");
}
