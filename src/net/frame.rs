//! Length-prefixed frames in the read buffer.

use super::MAX_FRAME;
use bytes::BytesMut;

/// Most bytes one read or write moves before the deadline is checked again.
/// Smaller chunks cost a system call each, which slows large requests down.
pub(super) const IO_CHUNK: usize = 256 * 1024;

/// Room to make for a read while the next frame's length is unknown.
pub(super) const FIRST_READ: usize = 8 * 1024;

/// Most buffered bytes walked before the caller gets a turn.
const SCAN_BUDGET: usize = 64 * 1024;

/// Body length announced by a frame prefix, if this client accepts it.
fn body_len(prefix: [u8; 4]) -> Option<usize> {
    let size = i32::from_be_bytes(prefix);
    (0..=MAX_FRAME)
        .contains(&size)
        .then(|| usize::try_from(size).ok())?
}

/// What the buffer holds at a frame boundary.
pub(super) enum FrameAt {
    /// Fewer than four bytes, so the length is not known yet.
    Short,
    /// A length this client does not accept.
    Rejected(i32),
    /// The frame ends here, which can be past the end of the buffer.
    Ends(usize),
}

pub(super) fn frame_at(buf: &[u8], start: usize) -> FrameAt {
    let Some(prefix) = buf.get(start..).and_then(|rest| rest.first_chunk::<4>()) else {
        return FrameAt::Short;
    };
    match body_len(*prefix).and_then(|len| start.checked_add(4)?.checked_add(len)) {
        Some(end) => FrameAt::Ends(end),
        None => FrameAt::Rejected(i32::from_be_bytes(*prefix)),
    }
}

/// True when `buf` starts with a full frame, or with a length the reader will reject.
pub(super) fn frame_ready(buf: &[u8]) -> bool {
    match frame_at(buf, 0) {
        FrameAt::Short => false,
        FrameAt::Rejected(_) => true,
        FrameAt::Ends(end) => end <= buf.len(),
    }
}

/// Grow `buf` once to the known frame size, instead of doubling up to it.
pub(super) fn reserve_frame(buf: &mut BytesMut, total: usize) {
    buf.reserve(total.saturating_sub(buf.len()));
}

/// After a frame used up the read buffer, make room for another of the same size.
///
/// [`BytesMut::split_to`] leaves no spare capacity when the frame filled the
/// allocation. The next read would otherwise start small and copy the prefix
/// into a new buffer once the length is known.
pub(super) fn restore_read_capacity(buf: &mut BytesMut, frame_len: usize) {
    if buf.capacity() == 0 {
        reserve_frame(buf, frame_len);
    }
}

/// How many bytes to read next, and where the open frame ends if that is known.
///
/// Complete frames are skipped, and `scanned` remembers them for the next call.
pub(super) fn next_read(buf: &[u8], scanned: &mut usize) -> (usize, Option<usize>) {
    while let FrameAt::Ends(end) = frame_at(buf, *scanned) {
        if end > buf.len() {
            return (end - buf.len(), Some(end));
        }
        *scanned = end;
    }
    (FIRST_READ, None)
}

pub(super) enum Scan {
    /// The buffer holds a length this client does not accept.
    Rejected,
    /// Every complete frame was walked.
    Done,
    /// More complete frames are buffered. Yield before walking the rest.
    More,
}

/// Look for a bad length, moving `scanned` past the complete frames.
///
/// A long run of empty frames is legal, so one call walks a bounded slice.
pub(super) fn scan_frames(buf: &[u8], scanned: &mut usize) -> Scan {
    let limit = scanned.saturating_add(SCAN_BUDGET);
    loop {
        match frame_at(buf, *scanned) {
            FrameAt::Rejected(_) => return Scan::Rejected,
            FrameAt::Ends(end) if end <= buf.len() => {
                if *scanned >= limit {
                    return Scan::More;
                }
                *scanned = end;
            }
            FrameAt::Ends(_) | FrameAt::Short => return Scan::Done,
        }
    }
}

/// Whether `buf` holds a bad length, giving other tasks a turn between slices.
pub(super) async fn has_bad_length(buf: &[u8]) -> bool {
    let mut scanned = 0;
    loop {
        match scan_frames(buf, &mut scanned) {
            Scan::Rejected => return true,
            Scan::Done => return false,
            Scan::More => tokio::task::yield_now().await,
        }
    }
}

/// Frame boundaries on the decrypted byte stream. The owner's reads and the
/// idle watch can each receive part of the same prefix or response.
#[derive(Default)]
pub(super) struct FrameProgress {
    prefix: u32,
    prefix_bytes: u8,
    body_left: usize,
    pub(super) rejected: bool,
}

impl FrameProgress {
    pub(super) fn observe(&mut self, mut bytes: &[u8]) {
        while !self.rejected {
            let skip = self.body_left.min(bytes.len());
            self.body_left -= skip;
            let Some((&byte, rest)) = bytes.split_at(skip).1.split_first() else {
                return;
            };
            bytes = rest;
            self.prefix = (self.prefix << 8) | u32::from(byte);
            self.prefix_bytes += 1;
            if self.prefix_bytes == 4 {
                match body_len(self.prefix.to_be_bytes()) {
                    Some(len) => self.body_left = len,
                    None => self.rejected = true,
                }
                self.prefix = 0;
                self.prefix_bytes = 0;
            }
        }
    }
}

#[cfg(test)]
mod tests;
