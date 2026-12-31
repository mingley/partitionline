use super::*;
use crate::admin::{
    CONFIG_RESOURCE_BROKER, CONFIG_RESOURCE_BROKER_LOGGER, CONFIG_RESOURCE_CLIENT_METRICS,
    CONFIG_RESOURCE_GROUP, CONFIG_RESOURCE_TOPIC,
};
use crate::protocol::admin::{
    encode_list_config_resources_response, AlterConfigOp, AlterConfigOpType, ConfigSource,
    ConfigSynonym, ConfigType, ListConfigResourcesResponse, TopicConfig, ALTER_CONFIG_APPEND,
    ALTER_CONFIG_DELETE, ALTER_CONFIG_SET, ALTER_CONFIG_SUBTRACT, CONFIG_SOURCE_DEFAULT,
    CONFIG_SOURCE_DYNAMIC_GROUP, CONFIG_SOURCE_DYNAMIC_TOPIC, CONFIG_SOURCE_UNKNOWN,
    CONFIG_TYPE_INT, CONFIG_TYPE_PASSWORD, CONFIG_TYPE_STRING, CONFIG_TYPE_UNKNOWN,
};

#[test]
fn list_config_resources_response_config_resources_matches_java() {
    // Java 4.1.0 ListConfigResourcesResponse.configResources maps
    // each ConfigResource (Type.forId, resourceName). Unknown ids
    // are UNKNOWN (0). Official Java
    // ListConfigResourcesResponse.configResources (4.1.0; 4.0.0 404
    // as the current name). ListedConfigResource::to_config_resource
    // keeps the wire id. This crate speaks 0-1. This is not error()
    // / errorCounts / getErrorResponse / supportedResourceTypes /
    // Builder.build.
    assert!(ListConfigResourcesResponse::new(0, Vec::new())
        .config_resources()
        .is_empty());
    let full = ListConfigResourcesResponse::new(
        crate::error::INVALID_REQUEST,
        vec![
            ListedConfigResource::new("t", CONFIG_RESOURCE_TOPIC),
            ListedConfigResource::new("1", CONFIG_RESOURCE_BROKER),
            ListedConfigResource::new("r", CONFIG_RESOURCE_CLIENT_METRICS),
            ListedConfigResource::new("g", CONFIG_RESOURCE_GROUP),
            ListedConfigResource::new("x", 99),
        ],
    );
    assert_eq!(
        full.config_resources(),
        vec![
            ConfigResource::topic("t"),
            ConfigResource::broker(1),
            ConfigResource::of(ConfigResourceType::ClientMetrics, "r"),
            ConfigResource::group("g"),
            ConfigResource {
                resource_type: 0,
                name: "x".into(),
                keys: None,
            },
        ]
    );
    assert!(full.config_resources().iter().all(|r| r.keys.is_none()));
    assert_eq!(
        ListedConfigResource::new("x", 99)
            .to_config_resource()
            .resource_type,
        99,
        "to_config_resource keeps the wire id; configResources uses Type.forId"
    );

    let metrics = ListConfigResourcesResponse::new(
        0,
        vec![ListedConfigResource::new(
            "r",
            CONFIG_RESOURCE_CLIENT_METRICS,
        )],
    );
    for version in 0..=1_i16 {
        let mut buf = BytesMut::new();
        encode_list_config_resources_response(&mut buf, version, &metrics).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_list_config_resources_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.config_resources(),
            vec![ConfigResource::of(ConfigResourceType::ClientMetrics, "r")],
            "ListConfigResources v{version} configResources must convert the decoded listing"
        );
        assert!(
            cur.is_empty(),
            "ListConfigResources v{version} configResources leftover-empty; leftover {} bytes",
            cur.len()
        );
    }

    let unknown = ListConfigResourcesResponse::new(0, vec![ListedConfigResource::new("x", 99)]);
    let mut v1 = BytesMut::new();
    encode_list_config_resources_response(&mut v1, 1, &unknown).unwrap();
    let mut cur = v1.as_ref();
    let decoded = decode_list_config_resources_response(&mut cur, 1).unwrap();
    assert_eq!(
        decoded.config_resources.first().map(|r| r.resource_type),
        Some(99)
    );
    assert_eq!(
        decoded.config_resources(),
        vec![ConfigResource {
            resource_type: 0,
            name: "x".into(),
            keys: None,
        }]
    );
    assert!(
        cur.is_empty(),
        "ListConfigResources v1 configResources leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn config_get_and_replacement_match_java() {
    let entry = ConfigEntry::new("retention.ms", Some("1000".into()));
    let config = Config::new([entry.clone()]);
    assert_eq!(config.entries(), std::slice::from_ref(&entry));
    assert_eq!(config.get("retention.ms"), Some(&entry));
    assert_eq!(config.get("missing"), None);
    let described = DescribeConfigsResult {
        error_code: 0,
        error_message: None,
        resource_type: CONFIG_RESOURCE_TOPIC,
        name: "t".into(),
        entries: vec![entry.clone()],
    };
    assert_eq!(described.config().get("retention.ms"), Some(&entry));
    assert_eq!(described.name(), "t");
    assert_eq!(described.error_code(), 0);
    assert_eq!(described.entries().len(), 1);
    assert_eq!(entry.name(), "retention.ms");
    assert_eq!(entry.value(), Some("1000"));
    let replacement = ConfigReplacement::from_config(ConfigResource::topic("t"), &config);
    assert_eq!(replacement.resource.name, "t");
    assert_eq!(
        replacement.configs,
        vec![("retention.ms".into(), Some("1000".into()))]
    );
    let by_resource = crate::protocol::admin::DescribeConfigsResponse::result_map(
        std::slice::from_ref(&described),
    );
    assert_eq!(
        by_resource.get(&ConfigResource::topic("t")),
        Some(&described)
    );
    let unknown_type = DescribeConfigsResult {
        error_code: 0,
        error_message: None,
        resource_type: 99,
        name: "x".into(),
        entries: Vec::new(),
    };
    let unknown_map = crate::protocol::admin::DescribeConfigsResponse::result_map(
        std::slice::from_ref(&unknown_type),
    );
    assert_eq!(
        unknown_map.get(&ConfigResource {
            resource_type: 0,
            name: "x".into(),
            keys: None,
        }),
        Some(&unknown_type)
    );
}

#[test]
fn alter_configs_errors_match_java() {
    let ok = AlterConfigsResourceResult::error(CONFIG_RESOURCE_TOPIC, "t", 0);
    let bad = AlterConfigsResourceResult::error(
        CONFIG_RESOURCE_BROKER,
        "1",
        crate::error::INVALID_REQUEST,
    );
    let results = [ok, bad];
    let errors = crate::protocol::admin::AlterConfigsResponse::errors(&results);
    assert_eq!(errors.len(), 2);
    assert_eq!(
        errors.get(&ConfigResource::topic("t")),
        Some(&crate::error::ApiError::NONE)
    );
    let broker = errors.get(&ConfigResource::broker(1)).unwrap();
    assert_eq!(broker.error(), crate::error::INVALID_REQUEST);
    assert!(broker.message().is_none());
    assert_eq!(
        crate::protocol::admin::IncrementalAlterConfigsResponse::from_response_data(&results),
        errors
    );
}

#[test]
fn alter_configs_request_configs_match_java() {
    let resources = [
        AlterConfigsResource {
            resource_type: CONFIG_RESOURCE_TOPIC,
            name: "t".into(),
            configs: vec![TopicConfig {
                name: "retention.ms".into(),
                value: Some("1000".into()),
            }],
        },
        AlterConfigsResource {
            resource_type: 99,
            name: "x".into(),
            configs: vec![TopicConfig {
                name: "unset".into(),
                value: None,
            }],
        },
    ];
    let configs = crate::protocol::admin::AlterConfigsRequest::configs(&resources);
    assert_eq!(configs.len(), 2);
    assert_eq!(
        configs
            .get(&ConfigResource::topic("t"))
            .and_then(|c| c.get("retention.ms"))
            .and_then(ConfigEntry::value),
        Some("1000")
    );
    let unknown_key = ConfigResource {
        resource_type: 0,
        name: "x".into(),
        keys: None,
    };
    assert_eq!(
        configs
            .get(&unknown_key)
            .and_then(|c| c.get("unset"))
            .and_then(ConfigEntry::value),
        None
    );
    assert_eq!(
        configs.get(&unknown_key).map(|c| c.entries().len()),
        Some(1)
    );
}

#[test]
fn config_resource_type_matches_protocol_consts() {
    assert_eq!(i8::from(ConfigResourceType::Topic), CONFIG_RESOURCE_TOPIC);
    assert_eq!(i8::from(ConfigResourceType::Broker), CONFIG_RESOURCE_BROKER);
    assert_eq!(
        i8::from(ConfigResourceType::BrokerLogger),
        CONFIG_RESOURCE_BROKER_LOGGER
    );
    assert_eq!(
        i8::from(ConfigResourceType::ClientMetrics),
        CONFIG_RESOURCE_CLIENT_METRICS
    );
    assert_eq!(i8::from(ConfigResourceType::Group), CONFIG_RESOURCE_GROUP);
    assert_eq!(
        ConfigResource::topic("t").resource_type,
        i8::from(ConfigResourceType::Topic)
    );
    assert_eq!(ConfigResource::topic("t").name(), "t");
    assert_eq!(
        ConfigResource::topic("t").resource_type(),
        Some(ConfigResourceType::Topic)
    );
    assert!(!ConfigResource::topic("t").is_default());
    assert_eq!(
        ConfigResource::topic("t").to_string(),
        "ConfigResource(type=TOPIC, name='t')"
    );
    assert!(ConfigResource::of(ConfigResourceType::Broker, "").is_default());
    assert_eq!(
        ConfigResource::of(ConfigResourceType::Broker, "").to_string(),
        "ConfigResource(type=BROKER, name='')"
    );
    assert_eq!(ConfigResourceType::Topic.to_string(), "TOPIC");
    assert_eq!(ConfigResourceType::Topic.id(), CONFIG_RESOURCE_TOPIC);
    assert_eq!(ConfigResourceType::Broker.id(), CONFIG_RESOURCE_BROKER);
    assert_eq!(
        ConfigResourceType::BrokerLogger.id(),
        CONFIG_RESOURCE_BROKER_LOGGER
    );
    assert_eq!(
        ConfigResourceType::ClientMetrics.id(),
        CONFIG_RESOURCE_CLIENT_METRICS
    );
    assert_eq!(ConfigResourceType::Group.id(), CONFIG_RESOURCE_GROUP);
    assert_eq!(
        ConfigResourceType::from_id(CONFIG_RESOURCE_TOPIC),
        Some(ConfigResourceType::Topic)
    );
    assert_eq!(ConfigResourceType::from_id(99), None);
}

#[test]
fn config_type_and_source_match_wire_ids() {
    assert_eq!(i8::from(ConfigType::Unknown), CONFIG_TYPE_UNKNOWN);
    assert_eq!(i8::from(ConfigType::String), CONFIG_TYPE_STRING);
    assert_eq!(i8::from(ConfigType::Password), CONFIG_TYPE_PASSWORD);
    assert_eq!(ConfigType::from_id(CONFIG_TYPE_STRING), ConfigType::String);
    assert_eq!(ConfigType::from_id(99), ConfigType::Unknown);
    assert_eq!(ConfigType::Unknown.to_string(), "UNKNOWN");
    assert_eq!(ConfigType::Int.to_string(), "INT");
    assert_eq!(ConfigSource::Default.to_string(), "DEFAULT_CONFIG");
    assert_eq!(
        ConfigSource::DynamicTopic.to_string(),
        "DYNAMIC_TOPIC_CONFIG"
    );
    assert_eq!(i8::from(ConfigSource::Unknown), CONFIG_SOURCE_UNKNOWN);
    assert_eq!(
        i8::from(ConfigSource::DynamicTopic),
        CONFIG_SOURCE_DYNAMIC_TOPIC
    );
    assert_eq!(i8::from(ConfigSource::Default), CONFIG_SOURCE_DEFAULT);
    assert_eq!(
        i8::from(ConfigSource::DynamicGroup),
        CONFIG_SOURCE_DYNAMIC_GROUP
    );
    assert_eq!(
        ConfigSource::from_id(CONFIG_SOURCE_DEFAULT),
        ConfigSource::Default
    );
    assert_eq!(ConfigSource::from_id(-1), ConfigSource::Unknown);
    assert_eq!(ConfigSource::from_id(99), ConfigSource::Unknown);
    let def = ConfigEntry {
        name: "k".into(),
        value: Some("v".into()),
        read_only: false,
        source: CONFIG_SOURCE_DEFAULT,
        is_sensitive: false,
        synonyms: Vec::new(),
        config_type: CONFIG_TYPE_INT,
        documentation: None,
    };
    assert!(def.is_default());
    assert_eq!(def.source(), ConfigSource::Default);
    assert_eq!(def.config_type(), ConfigType::Int);
    assert_eq!(def.name(), "k");
    assert_eq!(def.value(), Some("v"));
    assert!(!def.is_sensitive());
    assert!(!def.is_read_only());
    assert!(def.synonyms().is_empty());
    assert!(def.documentation().is_none());
    let syn = ConfigSynonym {
        name: "k".into(),
        value: Some("v".into()),
        source: CONFIG_SOURCE_DEFAULT,
    };
    assert_eq!(syn.name(), "k");
    assert_eq!(syn.value(), Some("v"));
    assert_eq!(syn.source(), ConfigSource::Default);
    assert_eq!(
        syn.to_string(),
        "ConfigSynonym(name=k, value=v, source=DEFAULT_CONFIG)"
    );
    assert_eq!(
        def.to_string(),
        "ConfigEntry(name=k, value=v, source=DEFAULT_CONFIG, isSensitive=false, isReadOnly=false, synonyms=[], type=INT, documentation=null)"
    );
    let with_syn = ConfigEntry {
        synonyms: vec![syn.clone()],
        ..def.clone()
    };
    assert_eq!(
        with_syn.to_string(),
        "ConfigEntry(name=k, value=v, source=DEFAULT_CONFIG, isSensitive=false, isReadOnly=false, synonyms=[ConfigSynonym(name=k, value=v, source=DEFAULT_CONFIG)], type=INT, documentation=null)"
    );
}

#[test]
fn alter_config_op_type_matches_java() {
    assert_eq!(i8::from(AlterConfigOpType::Set), ALTER_CONFIG_SET);
    assert_eq!(AlterConfigOpType::Set.id(), ALTER_CONFIG_SET);
    assert_eq!(AlterConfigOpType::Delete.id(), ALTER_CONFIG_DELETE);
    assert_eq!(AlterConfigOpType::Append.id(), ALTER_CONFIG_APPEND);
    assert_eq!(AlterConfigOpType::Subtract.id(), ALTER_CONFIG_SUBTRACT);
    assert_eq!(i8::from(AlterConfigOpType::Delete), ALTER_CONFIG_DELETE);
    assert_eq!(i8::from(AlterConfigOpType::Append), ALTER_CONFIG_APPEND);
    assert_eq!(i8::from(AlterConfigOpType::Subtract), ALTER_CONFIG_SUBTRACT);
    assert_eq!(
        AlterConfigOpType::from_id(ALTER_CONFIG_SET),
        Some(AlterConfigOpType::Set)
    );
    assert_eq!(AlterConfigOpType::from_id(99), None);
    assert_eq!(AlterConfigOpType::Set.to_string(), "SET");
    assert_eq!(AlterConfigOpType::Delete.to_string(), "DELETE");
    assert_eq!(AlterConfigOpType::Append.to_string(), "APPEND");
    assert_eq!(AlterConfigOpType::Subtract.to_string(), "SUBTRACT");
    let entry = ConfigEntry::new("retention.ms", Some("1000".into()));
    let op = AlterConfig::from_entry(&entry, AlterConfigOpType::Set);
    assert_eq!(op.op_type(), Some(AlterConfigOpType::Set));
    assert_eq!(op.config_entry().name, "retention.ms");
    assert_eq!(op.config_entry().value.as_deref(), Some("1000"));
    assert_eq!(
        op.to_string(),
        "AlterConfigOp{opType=SET, configEntry=ConfigEntry(name=retention.ms, value=1000, source=UNKNOWN, isSensitive=false, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)}"
    );
    let unknown = AlterConfig {
        name: "k".into(),
        op: 99,
        value: None,
    };
    assert!(unknown.op_type().is_none());
    assert_eq!(
        unknown.to_string(),
        "AlterConfigOp{opType=null, configEntry=ConfigEntry(name=k, value=null, source=UNKNOWN, isSensitive=false, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)}"
    );
    assert_eq!(AlterConfigOp::set("k", "v").op, ALTER_CONFIG_SET);
}
