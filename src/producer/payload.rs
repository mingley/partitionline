//! Where accepted keys and values live until they are delivered.

use bytes::{Bytes, BytesMut};

use crate::producer::record::ProduceRecord;

/// Records with at most this many key and value bytes share an arena block.
const SMALL_PAYLOAD: usize = 1024;

const BLOCK: usize = 64 * 1024;

/// Packs small keys and values into shared blocks.
///
/// This saves the worker from freeing an allocation per record that another
/// thread made, and puts neighboring records next to each other in memory. A
/// block is freed with the last record in it, so a record that waits for a retry
/// must leave its block first. See [`detach`].
#[derive(Default)]
pub(crate) struct PayloadArena {
    block: BytesMut,
}

impl PayloadArena {
    /// Copy a small key and value into the current block.
    pub(crate) fn adopt(&mut self, rec: &mut ProduceRecord) {
        let size = payload_len(rec);
        if size == 0 || size > SMALL_PAYLOAD {
            return;
        }
        if self.block.capacity() < size {
            self.block = BytesMut::with_capacity(BLOCK);
        }
        for part in [&mut rec.key, &mut rec.value].into_iter().flatten() {
            self.block.extend_from_slice(part);
            *part = self.block.split().freeze();
        }
    }
}

fn payload_len(rec: &ProduceRecord) -> usize {
    let len = |part: &Option<Bytes>| part.as_ref().map_or(0, Bytes::len);
    len(&rec.key).saturating_add(len(&rec.value))
}

/// Give the record exact allocations of its own, except for a small key and
/// value, which [`PayloadArena::adopt`] copies when a worker accepts them.
pub(crate) fn own_large(rec: &mut ProduceRecord) {
    if !(1..=SMALL_PAYLOAD).contains(&payload_len(rec)) {
        own_payload(rec);
    }
    own_headers(rec);
}

/// Move a retried record out of its arena block.
pub(crate) fn detach(rec: &mut ProduceRecord) {
    if payload_len(rec) <= SMALL_PAYLOAD {
        own_payload(rec);
    }
}

fn own_payload(rec: &mut ProduceRecord) {
    rec.key = rec.key.take().map(compact);
    rec.value = rec.value.take().map(compact);
}

fn own_headers(rec: &mut ProduceRecord) {
    if rec.headers.capacity() == 0 {
        return;
    }
    let headers = std::mem::take(&mut rec.headers);
    rec.headers = headers.into_boxed_slice().into_vec();
    for header in &mut rec.headers {
        if header.key.capacity() != header.key.len() {
            header.key = std::mem::take(&mut header.key)
                .into_boxed_str()
                .into_string();
        }
        header.value = header.value.take().map(compact);
    }
}

/// Own exactly the visible bytes.
///
/// Converting through `Vec` exposes the whole allocation, including a prefix
/// hidden by `Bytes::slice`. Shared or custom owners copy; an exact, unique
/// allocation is reused.
fn compact(bytes: Bytes) -> Bytes {
    let visible: Vec<u8> = bytes.into();
    Bytes::from(visible.into_boxed_slice())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::records::Header;

    #[test]
    fn small_payloads_share_a_block_and_leave_it_when_detached() {
        let mut arena = PayloadArena::default();
        let mut first = ProduceRecord::to("t").key("k1").value("first");
        let mut second = ProduceRecord::to("t").value("second");
        arena.adopt(&mut first);
        arena.adopt(&mut second);
        let end = |bytes: &Bytes| bytes.as_ptr() as usize + bytes.len();
        let first_value = first.value.clone().unwrap();
        assert_eq!(
            end(&first_value),
            second.value.as_ref().unwrap().as_ptr() as usize
        );
        assert_eq!(
            (first.key.as_deref(), &first_value[..]),
            (Some(&b"k1"[..]), &b"first"[..])
        );
        drop(first_value);
        detach(&mut first);
        assert_eq!(first.value.as_deref(), Some(&b"first"[..]));
        let owned: Vec<u8> = first.value.take().unwrap().into();
        assert_eq!(owned.capacity(), owned.len());
        assert_eq!(second.value.as_deref(), Some(&b"second"[..]));
    }

    #[test]
    fn missing_and_empty_fields_stay_distinct() {
        let mut arena = PayloadArena::default();
        for rec in [
            ProduceRecord::to("t"),
            ProduceRecord::to("t").key("").value(""),
            ProduceRecord::to("t").key("").value("v"),
            ProduceRecord::to("t").value("v"),
        ] {
            let mut moved = rec.clone();
            own_large(&mut moved);
            arena.adopt(&mut moved);
            assert_eq!((&moved.key, &moved.value), (&rec.key, &rec.value));
            detach(&mut moved);
            assert_eq!((&moved.key, &moved.value), (&rec.key, &rec.value));
        }
    }

    #[test]
    fn a_large_exact_payload_is_not_copied() {
        let value = Bytes::from(vec![b'v'; SMALL_PAYLOAD + 1]);
        let pointer = value.as_ptr();
        let mut rec = ProduceRecord::to("t").value(value);
        own_large(&mut rec);
        PayloadArena::default().adopt(&mut rec);
        assert_eq!(rec.value.unwrap().as_ptr(), pointer);
    }

    #[test]
    fn compact_drops_hidden_prefix_and_excess_tail_capacity() {
        let large = Bytes::from(vec![b'v'; 4 * 1024 * 1024]);
        let tail = large.slice(large.len() - 64..);
        drop(large);
        let actual: Vec<u8> = compact(tail).into();
        assert_eq!(actual, vec![b'v'; 64]);
        assert_eq!(actual.capacity(), 64);
        let mut excessive = Vec::with_capacity(4 * 1024 * 1024);
        excessive.extend_from_slice(b"small");
        let actual: Vec<u8> = compact(Bytes::from(excessive)).into();
        assert_eq!(actual, b"small");
        assert_eq!(actual.capacity(), 5);
    }

    #[test]
    fn headers_keep_only_the_memory_they_need() {
        let mut headers = Vec::with_capacity(4096);
        let mut key = String::with_capacity(4 * 1024 * 1024);
        key.push_str("世界");
        headers.push(Header { key, value: None });
        headers.push(Header::new("empty", Bytes::new()));
        let mut record = ProduceRecord::to("t").value(Bytes::new()).headers(headers);
        own_large(&mut record);
        assert!(record.key.is_none());
        assert_eq!(record.value, Some(Bytes::new()));
        assert_eq!(record.headers.capacity(), 2);
        assert_eq!(record.headers[0].key, "世界");
        assert_eq!(record.headers[0].key.capacity(), "世界".len());
        assert!(record.headers[0].value.is_none());
        assert_eq!(record.headers[1].value, Some(Bytes::new()));
    }
}
