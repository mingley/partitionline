//! Reading response frames.

use super::correlation::{check_parse_response_correlation, is_reserved_correlation_id};
use super::deadline::Deadline;
use super::frame::{
    frame_at, frame_ready, has_bad_length, reserve_frame, restore_read_capacity, FrameAt, IO_CHUNK,
};
use super::link::CloseOnDrop;
use super::transport::ConnIo;
use super::write::{peer_closed, poll_fill};
use super::BrokerConn;
use crate::error::{Error, Result};
use crate::protocol::header::{decode_response_header, RequestHeader};
use bytes::{BufMut, Bytes};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;

impl BrokerConn {
    /// Take the bytes the idle watch already read. Call it with the stream leased.
    pub(super) fn drain_prefetch(&mut self) {
        let mut queued = self.link.prefetch.lock();
        if !queued.is_empty() {
            self.read_buf.extend_from_slice(&queued.split());
        }
    }

    async fn close_if_bad_length(&mut self) -> Result<()> {
        if has_bad_length(&self.read_buf).await {
            self.close_and_release().await;
            return Err(Error::protocol("invalid frame size"));
        }
        Ok(())
    }

    /// Wait until at least one response byte is buffered.
    ///
    /// Bytes already queued on the socket are taken straight into the frame
    /// buffer, up through one complete frame. Cancellation leaves the socket
    /// open, and the next framed read uses what this call stored.
    pub(crate) async fn inbound_ready(&mut self) -> Result<()> {
        if !self.read_buf.is_empty() {
            return self.close_if_bad_length().await;
        }
        let link = Arc::clone(&self.link);
        let mut lease = link.lease().await;
        // The idle watch may have stored the response and then seen the
        // broker leave. Those bytes still belong to this read.
        self.drain_prefetch();
        if !self.read_buf.is_empty() {
            drop(lease);
            return self.close_if_bad_length().await;
        }
        let mut last_park = Instant::now();
        let result = loop {
            match poll_fn(|cx| self.poll_response(&mut lease.io, cx)).await {
                Ok(true) => break Ok(()),
                Err(error) => break Err(error),
                // A peer with the whole frame queued stays ready. Yield so a
                // deadline beside this read can stop it, and sometimes sleep so
                // a current-thread timer can advance.
                Ok(false) if last_park.elapsed() >= Duration::from_millis(5) => {
                    tokio::time::sleep(Duration::from_micros(50)).await;
                    last_park = Instant::now();
                }
                Ok(false) => tokio::task::yield_now().await,
            }
        };
        drop(lease);
        self.close_if_bad_length().await?;
        self.release_if_closed().await;
        result
    }

    /// Read one chunk. Ready with `true` once there is enough to return.
    fn poll_response(&mut self, io: &mut ConnIo, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        if self.is_closed() {
            return Poll::Ready(Err(Error::Closed));
        }
        if frame_ready(&self.read_buf) {
            return Poll::Ready(Ok(true));
        }
        match poll_fill(io, &mut self.read_buf, &mut 0, cx) {
            Poll::Pending if self.read_buf.is_empty() => Poll::Pending,
            Poll::Pending => Poll::Ready(Ok(true)),
            Poll::Ready(Err(error)) => Poll::Ready(Err(error.into())),
            Poll::Ready(Ok(0)) => {
                // Keep any bytes already read, but the peer is gone.
                self.close();
                Poll::Ready(if self.read_buf.is_empty() {
                    Err(peer_closed().into())
                } else {
                    Ok(true)
                })
            }
            Poll::Ready(Ok(_)) => Poll::Ready(Ok(frame_ready(&self.read_buf))),
        }
    }

    pub(super) async fn read_frame(&mut self, deadline: Deadline) -> Result<Bytes> {
        loop {
            let buffered = self.read_buf.len();
            match frame_at(&self.read_buf, 0) {
                FrameAt::Rejected(size) => {
                    self.close_and_release().await;
                    return Err(Error::protocol(format!("invalid frame size {size}")));
                }
                FrameAt::Ends(end) if end <= buffered => {
                    let mut frame = self.read_buf.split_to(end);
                    drop(frame.split_to(4));
                    restore_read_capacity(&mut self.read_buf, end);
                    return Ok(frame.freeze());
                }
                FrameAt::Ends(end) => reserve_frame(&mut self.read_buf, end),
                FrameAt::Short => {}
            }
            let link = Arc::clone(&self.link);
            let mut lease = match link.lease_by(deadline).await {
                Ok(lease) => lease,
                Err(error) => {
                    self.close();
                    return Err(error);
                }
            };
            self.drain_prefetch();
            if self.read_buf.len() > buffered {
                continue;
            }
            if self.is_closed() && self.read_buf.is_empty() {
                return Err(Error::Closed);
            }
            // The frame is reserved in full, but each read stops after one
            // chunk so the deadline is checked before the rest is copied.
            let read = deadline
                .run_io(async {
                    let mut limited = (&mut self.read_buf).limit(IO_CHUNK);
                    lease.io.read_buf(&mut limited).await
                })
                .await;
            drop(lease);
            let error = match read {
                Ok(0) => peer_closed().into(),
                Ok(_) => continue,
                Err(error) => error,
            };
            self.close_and_release().await;
            return Err(error);
        }
    }

    /// Read one response frame and check the correlation id bounded by `deadline`.
    pub async fn read_response_deadline(
        &mut self,
        api_key: i16,
        api_version: i16,
        correlation: i32,
        deadline: Deadline,
    ) -> Result<Bytes> {
        self.check_open()?;
        let guard = CloseOnDrop::new(&self.link);
        let body = self
            .read_response_resumable(api_key, api_version, correlation, deadline)
            .await?;
        guard.complete();
        Ok(body)
    }

    /// Like [`Self::read_response_deadline`], but a cancelled read keeps the
    /// connection open. The bytes stay buffered for the next call.
    pub(super) async fn read_response_resumable(
        &mut self,
        api_key: i16,
        api_version: i16,
        correlation: i32,
        deadline: Deadline,
    ) -> Result<Bytes> {
        self.check_open()?;
        let mut body = self.read_frame(deadline).await?;
        let header = decode_response_header(&mut body, api_key, api_version)?;
        if header.correlation_id != correlation {
            self.close_and_release().await;
            check_parse_response_correlation(
                &RequestHeader {
                    api_key,
                    api_version,
                    correlation_id: correlation,
                    client_id: Some(self.client_id.clone()),
                },
                &header,
            )?;
        }
        if !is_reserved_correlation_id(correlation) {
            self.in_flight = self.in_flight.saturating_sub(1);
        }
        self.touch();
        Ok(body)
    }

    /// Read one response frame and check the correlation id.
    pub async fn read_response(
        &mut self,
        api_key: i16,
        api_version: i16,
        correlation: i32,
        request_timeout: Duration,
    ) -> Result<Bytes> {
        let deadline = Deadline::from_timeout(request_timeout);
        self.read_response_deadline(api_key, api_version, correlation, deadline)
            .await
    }
}

#[cfg(test)]
mod tests;
