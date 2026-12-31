//! Send requests to the controller.

use super::topics::{NewPartitions, NewTopic};
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{DeleteTopicState, TopicResult};
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::time::Instant;

/// A topic in a request, named or given by ID.
pub(super) trait TopicKey {
    fn name(&self) -> Option<&str>;
    fn topic_id(&self) -> [u8; 16] {
        [0; 16]
    }
}

impl TopicKey for NewTopic {
    fn name(&self) -> Option<&str> {
        Some(&self.name)
    }
}

impl TopicKey for NewPartitions {
    fn name(&self) -> Option<&str> {
        Some(&self.name)
    }
}

impl TopicKey for DeleteTopicState {
    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
    fn topic_id(&self) -> [u8; 16] {
        self.topic_id
    }
}

/// Finds which requested topic a result belongs to. The first copy of a
/// repeated topic wins.
struct TopicSlots<'a> {
    by_name: HashMap<&'a str, usize>,
    by_id: HashMap<[u8; 16], usize>,
}

impl<'a> TopicSlots<'a> {
    fn new<T: TopicKey>(topics: &'a [T]) -> Self {
        let mut by_name = HashMap::new();
        let mut by_id = HashMap::new();
        for (index, topic) in topics.iter().enumerate() {
            if let Some(name) = topic.name() {
                let _ = by_name.entry(name).or_insert(index);
            } else if topic.topic_id() != [0; 16] {
                let _ = by_id.entry(topic.topic_id()).or_insert(index);
            }
        }
        Self { by_name, by_id }
    }

    fn find(&self, result: &TopicResult) -> Option<usize> {
        let by_name = self.by_name.get(result.name.as_str()).copied();
        let by_id = self.by_id.get(&result.topic_id).copied();
        by_name.into_iter().chain(by_id).min()
    }
}

impl Admin {
    /// Send one request to the controller and decode the reply.
    ///
    /// `moved` says whether the reply is `NOT_CONTROLLER`. That reply, or a
    /// lost connection, drops the socket, finds the controller again and
    /// retries until `deadline`.
    pub(super) async fn call_controller<T>(
        &mut self,
        (api_key, version): (i16, i16),
        deadline: Instant,
        encode: impl Fn(&mut BytesMut) -> Result<()>,
        decode: impl Fn(&mut Bytes) -> Result<T>,
        moved: impl Fn(&T) -> bool,
    ) -> Result<T> {
        let mut attempt = 0u32;
        loop {
            if self.cluster.controller().is_err() {
                self.refresh_broker_directory(deadline).await?;
            }
            let node = self.cluster.controller()?;
            let mut payload = BytesMut::new();
            encode(&mut payload)?;
            let body = self
                .send_to_node(node, (api_key, version), &payload, deadline)
                .await;
            let lost_connection = match body {
                Ok(mut body) => {
                    let reply = decode(&mut body)?;
                    if !moved(&reply) {
                        return Ok(reply);
                    }
                    false
                }
                Err(error) if error.is_retriable() => true,
                Err(error) => return Err(error),
            };
            self.forget_controller();
            self.drop_node_conn(node).await;
            self.wait_retry(&mut attempt, deadline).await?;
            if !lost_connection {
                self.refresh_broker_directory(deadline).await?;
            }
        }
    }

    /// Send a per-topic request to the controller and return one result for
    /// each of `topics`, in order.
    ///
    /// With `retry_on_quota` set, topics that answer
    /// `THROTTLING_QUOTA_EXCEEDED` are sent again until `deadline`.
    pub(super) async fn call_controller_per_topic<T: TopicKey>(
        &mut self,
        (api_key, version): (i16, i16),
        topics: &[T],
        deadline: Instant,
        retry_on_quota: bool,
        encode: impl Fn(&mut BytesMut, &[&T]) -> Result<()>,
        decode: impl Fn(&mut Bytes) -> Result<Vec<TopicResult>>,
    ) -> Result<Vec<TopicResult>> {
        let slots = TopicSlots::new(topics);
        let mut finished: Vec<Option<TopicResult>> = Vec::new();
        finished.resize_with(topics.len(), || None);
        let mut pending: Vec<&T> = topics.iter().collect();
        let mut attempt = 0u32;
        loop {
            let results = self
                .call_controller(
                    (api_key, version),
                    deadline,
                    |buf| encode(buf, &pending),
                    &decode,
                    |results| {
                        results
                            .iter()
                            .any(|r| r.error_code == error::NOT_CONTROLLER)
                    },
                )
                .await?;
            pending.clear();
            for result in results {
                let Some(index) = slots.find(&result) else {
                    continue;
                };
                if retry_on_quota && result.error_code == error::THROTTLING_QUOTA_EXCEEDED {
                    pending.extend(topics.get(index));
                } else if let Some(entry) = finished.get_mut(index) {
                    *entry = Some(result);
                }
            }
            if pending.is_empty() {
                return topics
                    .iter()
                    .zip(finished)
                    .map(|(topic, result)| {
                        result.ok_or_else(|| {
                            let name = topic.name().unwrap_or("topic id");
                            Error::protocol(format!("broker sent no result for {name}"))
                        })
                    })
                    .collect();
            }
            self.wait_retry(&mut attempt, deadline).await?;
        }
    }
}

#[cfg(test)]
mod tests;
