//! Writing while still reading, so two full buffers cannot deadlock.

use super::frame::{next_read, reserve_frame, scan_frames, Scan, IO_CHUNK};
use super::MAX_FRAME;
use bytes::{BufMut, BytesMut};
use std::future::{poll_fn, Future};
use std::io;
use std::pin::{pin, Pin};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

/// Write all of `bytes`. While the socket refuses them, read what the peer is
/// sending into `read_buf`, because it may be waiting for that before it reads.
///
/// Each poll moves at most one chunk and then yields, so a deadline around this
/// call can stop a peer that keeps the socket ready.
pub(super) async fn write_all_pump<S>(
    stream: &mut S,
    read_buf: &mut BytesMut,
    mut bytes: &[u8],
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut scanned = 0;
    poll_fn(|cx| {
        if bytes.is_empty() {
            return Poll::Ready(Ok(()));
        }
        // One max frame is enough for responses that were already on the wire.
        // A peer that sends more, or a bad length, is not reading.
        let scan = scan_frames(read_buf, &mut scanned);
        let too_much = usize::try_from(MAX_FRAME).is_ok_and(|max| read_buf.len() > max);
        if too_much || matches!(scan, Scan::Rejected) {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "stalled write buffered more than one max frame",
            )));
        }
        if matches!(scan, Scan::Done) {
            let chunk = bytes.get(..IO_CHUNK).unwrap_or(bytes);
            match Pin::new(&mut *stream).poll_write(cx, chunk) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "broker write returned 0",
                    )));
                }
                Poll::Ready(Ok(n)) => {
                    bytes = bytes.get(n..).unwrap_or_default();
                    if bytes.is_empty() {
                        return Poll::Ready(Ok(()));
                    }
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => match poll_fill(stream, read_buf, &mut scanned, cx) {
                    Poll::Ready(Ok(0)) => return Poll::Ready(Err(peer_closed())),
                    Poll::Ready(Ok(_)) => {}
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => return Poll::Pending,
                },
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

/// Read up to one chunk of the open frame straight into `read_buf`.
///
/// Dropping the read while it is pending loses nothing: `read_buf` only
/// advances once bytes have arrived.
pub(super) fn poll_fill<S: AsyncRead + Unpin>(
    stream: &mut S,
    read_buf: &mut BytesMut,
    scanned: &mut usize,
    cx: &mut Context<'_>,
) -> Poll<io::Result<usize>> {
    let (budget, frame_end) = next_read(read_buf, scanned);
    reserve_frame(read_buf, frame_end.unwrap_or(read_buf.len() + budget));
    let mut limited = read_buf.limit(budget.min(IO_CHUNK));
    pin!(stream.read_buf(&mut limited)).poll(cx)
}

pub(super) fn peer_closed() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "broker closed connection")
}

#[cfg(test)]
mod tests;
