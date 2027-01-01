//! Writing requests and round trips.

use super::deadline::Deadline;
use super::link::CloseOnDrop;
use super::session::session_expired;
use super::write::write_all_pump;
use super::BrokerConn;
use crate::error::{Error, Result};
use crate::protocol::buf::i32_from_usize;
use crate::protocol::header::encode_request_header_fields;
use bytes::{BufMut, Bytes, BytesMut};
use std::sync::Arc;
use std::time::{Duration, Instant};

impl BrokerConn {
    /// Write `bytes` bounded by `deadline` or fail with [`Error::Timeout`].
    ///
    /// If write fails, times out, or is cancelled, marks this connection
    /// permanently closed so no partial frame can corrupt subsequent use.
    pub async fn write_all_deadline(&mut self, bytes: &[u8], deadline: Deadline) -> Result<()> {
        self.write_parts(bytes, &[], deadline).await
    }

    async fn write_parts(&mut self, head: &[u8], tail: &[u8], deadline: Deadline) -> Result<()> {
        self.check_open()?;
        let guard = CloseOnDrop::new(&self.link);
        let link = Arc::clone(&self.link);
        let mut lease = link.lease_by(deadline).await?;
        self.drain_prefetch();
        let wrote = deadline
            .run_io(async {
                write_all_pump(&mut *lease.io, &mut self.read_buf, head).await?;
                write_all_pump(&mut *lease.io, &mut self.read_buf, tail).await
            })
            .await;
        drop(lease);
        if let Err(error) = wrote {
            // Shut the socket down here, so the broker is gone before the
            // caller sees the error.
            self.close_and_release().await;
            return Err(error);
        }
        guard.complete();
        self.touch();
        Ok(())
    }

    /// Write `bytes` or fail with [`Error::Timeout`].
    pub async fn write_all_timeout(
        &mut self,
        bytes: &[u8],
        request_timeout: Duration,
    ) -> Result<()> {
        self.write_all_deadline(bytes, Deadline::from_timeout(request_timeout))
            .await
    }

    /// Encode one request into the write buffer.
    ///
    /// Nothing is sent, so a request that cannot be encoded in time leaves
    /// the connection usable.
    fn encode_request(
        &mut self,
        api_key: i16,
        api_version: i16,
        correlation: i32,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        deadline: Deadline,
    ) -> Result<()> {
        let buf = &mut self.write_buf;
        buf.clear();
        buf.put_i32(0);
        encode_request_header_fields(
            buf,
            api_key,
            api_version,
            correlation,
            Some(self.client_id.as_str()),
        )?;
        encode_body(buf)?;
        let size = i32_from_usize(buf.len().saturating_sub(4))?;
        buf.get_mut(..4)
            .ok_or_else(|| Error::protocol("short length prefix"))?
            .copy_from_slice(&size.to_be_bytes());
        deadline.check_expired()
    }

    /// Encode an application request. Returns its correlation id.
    fn encode_application_request(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        deadline: Deadline,
    ) -> Result<i32> {
        self.check_open()?;
        if self.is_session_expired() {
            return Err(session_expired());
        }
        let correlation = self.next_correlation();
        self.encode_request(api_key, api_version, correlation, encode_body, deadline)?;
        Ok(correlation)
    }

    async fn write_encoded_request(&mut self, deadline: Deadline) -> Result<()> {
        // Take the buffer for the write, then put the same allocation back.
        let mut frame = std::mem::take(&mut self.write_buf);
        let result = self.write_parts(&frame, &[], deadline).await;
        frame.clear();
        self.write_buf = frame;
        result
    }

    /// Encode and write one request bounded by `deadline`. Returns the correlation id.
    pub async fn send_deadline(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        deadline: Deadline,
    ) -> Result<i32> {
        let correlation =
            self.encode_application_request(api_key, api_version, encode_body, deadline)?;
        self.write_encoded_request(deadline).await?;
        self.in_flight += 1;
        Ok(correlation)
    }

    /// Encode and write one request. Returns the correlation id.
    pub async fn send(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        request_timeout: Duration,
    ) -> Result<i32> {
        let deadline = Deadline::from_timeout(request_timeout);
        self.send_deadline(api_key, api_version, encode_body, deadline)
            .await
    }

    /// Write a request and read its response bounded by a single absolute `deadline`.
    pub async fn roundtrip_deadline(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let started = Instant::now();
        let correlation =
            self.encode_application_request(api_key, api_version, encode_body, deadline)?;
        let guard = CloseOnDrop::new(&self.link);
        self.write_encoded_request(deadline).await?;
        self.in_flight += 1;
        self.finish_roundtrip(started, guard, api_key, api_version, correlation, deadline)
            .await
    }

    async fn finish_roundtrip(
        &mut self,
        started: Instant,
        guard: CloseOnDrop,
        api_key: i16,
        api_version: i16,
        correlation: i32,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let result = self
            .read_response_deadline(api_key, api_version, correlation, deadline)
            .await;
        if let Some(stats) = &self.stats {
            stats.record(started.elapsed(), result.is_ok());
        }
        if result.is_ok() {
            guard.complete();
        }
        result
    }

    /// Write a request and read its response.
    ///
    /// One deadline covers the write and the whole response, so a slow peer
    /// cannot use up two timeouts.
    pub async fn roundtrip(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        request_timeout: Duration,
    ) -> Result<Bytes> {
        let deadline = Deadline::from_timeout(request_timeout);
        self.roundtrip_deadline(api_key, api_version, encode_body, deadline)
            .await
    }

    /// Write a SASL request and read its response bounded by a single absolute `deadline`.
    pub async fn roundtrip_sasl_deadline(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        deadline: Deadline,
    ) -> Result<Bytes> {
        self.check_open()?;
        if self.in_flight > 0 {
            return Err(Error::protocol(
                "cannot send SASL request while application requests are in-flight; pipeline must be quiesced first",
            ));
        }
        let started = Instant::now();
        let correlation = self.next_sasl_correlation();
        self.encode_request(api_key, api_version, correlation, encode_body, deadline)?;
        let guard = CloseOnDrop::new(&self.link);
        self.write_encoded_request(deadline).await?;
        self.finish_roundtrip(started, guard, api_key, api_version, correlation, deadline)
            .await
    }

    /// Write a SASL request and read its response.
    ///
    /// Java `SaslClientAuthenticator.nextRequestHeader`: correlation ids
    /// come from [`next_sasl_correlation_id`](super::next_sasl_correlation_id),
    /// not [`next_correlation_id`](super::next_correlation_id).
    pub async fn roundtrip_sasl(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        request_timeout: Duration,
    ) -> Result<Bytes> {
        let deadline = Deadline::from_timeout(request_timeout);
        self.roundtrip_sasl_deadline(api_key, api_version, encode_body, deadline)
            .await
    }
}

#[cfg(test)]
mod tests;
