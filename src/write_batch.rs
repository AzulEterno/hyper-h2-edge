//! Validated, optional connection output aggregation; independent of flow control.
use std::io;

/// Target encoded DATA buffer size for one server connection.
///
/// Aggregation copies full 16 KiB payloads. The larger buffer is reserved on
/// the first such DATA frame; short responses keep the original path and buffer.
/// Header buffers and pending stream bodies are outside this target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteBatchSize(usize);

impl WriteBatchSize {
    /// Minimum space for two ordinary DATA frames, including both frame headers.
    pub const MIN: usize =
        2 * (crate::frame::DEFAULT_MAX_FRAME_SIZE as usize + crate::frame::HEADER_LEN);

    /// Validate before changing a builder. No buffer is allocated here.
    ///
    /// Returns `InvalidInput` below [`Self::MIN`] or above `isize::MAX`.
    pub fn new(bytes: usize) -> io::Result<Self> {
        if bytes < Self::MIN || bytes > isize::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "HTTP2 write batch must fit two 16 KiB frames and an addressable allocation",
            ));
        }
        Ok(Self(bytes))
    }

    /// Configured target in encoded bytes, including DATA frame headers.
    pub fn get(self) -> usize {
        self.0
    }
}
