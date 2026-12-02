//! Line framing for a multi-frame response on one stream.
//!
//! A unary document has no added newline. A response that sends an
//! intermediate frame uses one JSON document and a trailing `\n` per frame.

use std::io;

/// Incremental boundary of one frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameBoundary {
    /// This prefix is the ordinary line protocol and does not end a frame yet.
    Line,
    /// More header bytes are needed before the total size can be determined.
    Need(usize),
    /// Total frame size, including its header or trailing newline.
    Frame(usize),
}

/// Application framing. Implementations inspect only the prefix.
pub trait StreamFraming: Send + Sync + 'static {
    /// # Errors
    ///
    /// Returns an I/O error when the prefix cannot be a frame of this protocol.
    fn boundary(&self, prefix: &[u8]) -> io::Result<FrameBoundary>;
}

/// Splits a response on `\n`. The newline is included in the frame size.
#[derive(Clone, Copy, Debug, Default)]
pub struct LineFraming;

impl StreamFraming for LineFraming {
    fn boundary(&self, prefix: &[u8]) -> io::Result<FrameBoundary> {
        match prefix.iter().position(|byte| *byte == b'\n') {
            Some(index) => Ok(FrameBoundary::Frame(index + 1)),
            None => Ok(FrameBoundary::Line),
        }
    }
}
