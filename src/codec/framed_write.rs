use crate::codec::UserError;
use crate::codec::UserError::*;
use crate::frame::{self, Frame, FrameSize};
use crate::hpack;

use bytes::{Buf, BufMut, BytesMut};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::io::poll_write_buf;

use std::io::{self, Cursor};

// A macro to get around a method needing to borrow &mut self
macro_rules! limited_write_buf {
    ($self:expr) => {{
        let limit = $self.max_frame_size() + frame::HEADER_LEN;
        $self.buf.get_mut().limit(limit)
    }};
}

#[derive(Debug)]
pub struct FramedWrite<T, B> {
    /// Upstream `AsyncWrite`
    inner: T,
    final_flush_done: bool,

    encoder: Encoder<B>,
}

#[derive(Debug)]
struct Encoder<B> {
    /// HPACK encoder
    hpack: hpack::Encoder,

    /// Write buffer
    ///
    /// TODO: Should this be a ring buffer?
    buf: Cursor<BytesMut>,

    /// Next frame to encode
    next: Option<Next<B>>,

    // Only a contiguous suffix of full DATA frames can be interrupted.
    // Retain encoded bytes here, never another stream or payload handle.
    batch: Option<Batch>,
    batch_limit: usize,
    accept_pending: bool,

    /// Last data frame
    last_data_frame: Option<frame::Data<B>>,

    /// Max frame size, this is specified by the peer
    max_frame_size: FrameSize,

    /// Chain payloads bigger than this.
    chain_threshold: usize,

    /// Min buffer required to attempt to write a frame
    min_buffer_capacity: usize,
}

#[derive(Debug)]
enum Next<B> {
    Data(frame::Data<B>),
    Continuation(frame::Continuation),
}

/// Initialize the connection with this amount of write buffer.
///
/// The minimum MAX_FRAME_SIZE is 16kb, so always be able to send a HEADERS
/// frame that big.
const DEFAULT_BUFFER_CAPACITY: usize = 16 * 1_024;

/// Chain payloads bigger than this when vectored I/O is enabled. The remote
/// will never advertise a max frame size less than this (well, the spec says
/// the max frame size can't be less than 16kb, so not even close).
const CHAIN_THRESHOLD: usize = 256;

/// Chain payloads bigger than this when vectored I/O is **not** enabled.
/// A larger value in this scenario will reduce the number of small and
/// fragmented data being sent, and hereby improve the throughput.
const CHAIN_THRESHOLD_WITHOUT_VECTORED_IO: usize = 1024;

// TODO: Make generic
impl<T, B> FramedWrite<T, B>
where
    T: AsyncWrite + Unpin,
    B: Buf,
{
    pub fn new(inner: T) -> FramedWrite<T, B> {
        let chain_threshold = if inner.is_write_vectored() {
            CHAIN_THRESHOLD
        } else {
            CHAIN_THRESHOLD_WITHOUT_VECTORED_IO
        };
        FramedWrite {
            inner,
            final_flush_done: false,
            encoder: Encoder {
                hpack: hpack::Encoder::default(),
                buf: Cursor::new(BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY)),
                next: None,
                batch: None,
                batch_limit: crate::WriteBatchSize::default().get(),
                accept_pending: false,
                last_data_frame: None,
                max_frame_size: frame::DEFAULT_MAX_FRAME_SIZE,
                chain_threshold,
                min_buffer_capacity: chain_threshold + frame::HEADER_LEN,
            },
        }
    }

    /// Returns `Ready` when `send` is able to accept a frame
    ///
    /// Calling this function may result in the current contents of the buffer
    /// to be flushed to `T`.
    pub fn poll_ready(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        if !self.encoder.has_capacity() {
            // Try flushing
            ready!(self.flush(cx))?;

            if !self.encoder.has_capacity() {
                return Poll::Pending;
            }
        }

        Poll::Ready(Ok(()))
    }

    /// Returns whether a frame can be buffered without first flushing the
    /// underlying I/O object.
    pub(crate) fn has_capacity(&self) -> bool {
        self.encoder.has_capacity()
    }

    pub(crate) fn can_preempt(&self) -> bool {
        self.encoder.slot().is_some()
    }

    #[cold]
    pub(crate) fn buffer_control(&mut self, item: Frame<B>) -> Result<(), UserError> {
        if let Some((at, mut batch)) = self.encoder.slot() {
            let buf = self.encoder.buf.get_mut();
            let old = buf.len();
            match item {
                Frame::Ping(f) => f.encode(buf),
                Frame::GoAway(f) => f.encode(buf),
                Frame::Settings(f) => f.encode(buf),
                Frame::Reset(f) => f.encode(buf),
                Frame::WindowUpdate(f) => f.encode(buf),
                _ => return self.buffer(item),
            }
            let len = buf.len() - old;
            buf[at..].rotate_right(len);
            batch.start = at + len;
            batch.controls += 1;
            self.encoder.batch = Some(batch);
            Ok(())
        } else {
            self.buffer(item)
        }
    }

    /// Buffer a frame.
    ///
    /// `poll_ready` must be called first to ensure that a frame may be
    /// accepted.
    pub fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
        self.encoder.buffer(item)
    }

    /// Flush buffered data to the wire
    pub fn flush(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        let span = tracing::trace_span!("FramedWrite::flush");
        let _e = span.enter();

        loop {
            while !self.encoder.is_empty() {
                let n = match self.encoder.next {
                    Some(Next::Data(ref mut frame)) => {
                        tracing::trace!(queued_data_frame = true);
                        let mut buf = (&mut self.encoder.buf).chain(frame.payload_mut());
                        ready!(poll_write_buf(Pin::new(&mut self.inner), cx, &mut buf))?
                    }
                    _ => {
                        tracing::trace!(queued_data_frame = false);
                        ready!(poll_write_buf(
                            Pin::new(&mut self.inner),
                            cx,
                            &mut self.encoder.buf
                        ))?
                    }
                };
                if n == 0 {
                    // No progress is possible; retrying would busy-loop.
                    tracing::trace!("write returned zero, but non-zero bytes remaining");
                    return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                }
            }

            match self.encoder.unset_frame() {
                ControlFlow::Continue => (),
                ControlFlow::Break => break,
            }
        }

        tracing::trace!("flushing buffer");
        // Flush the upstream
        ready!(Pin::new(&mut self.inner).poll_flush(cx))?;

        Poll::Ready(Ok(()))
    }

    /// Close the codec
    pub fn shutdown(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        if !self.final_flush_done {
            ready!(self.flush(cx))?;
            self.final_flush_done = true;
        }
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

const FULL_PAYLOAD: usize = frame::DEFAULT_MAX_FRAME_SIZE as usize;
const FULL_FRAME: usize = FULL_PAYLOAD + frame::HEADER_LEN;
const MAX_BATCH_CONTROLS: u8 = 4;
// PING and graceful GOAWAY have the largest eligible payloads (eight bytes).
const MAX_CONTROL_PAYLOAD: usize = 8;
const CONTROL_RESERVE: usize =
    MAX_BATCH_CONTROLS as usize * (frame::HEADER_LEN + MAX_CONTROL_PAYLOAD);
// Large targets grow incrementally, even when set to isize::MAX.
const FIRST_RESERVE_LIMIT: usize = 8 * FULL_FRAME;

#[derive(Clone, Copy, Debug)]
struct Batch {
    start: usize,
    // Inserting a control moves start, but does not consume the DATA budget.
    data_bytes: usize,
    controls: u8,
}

#[must_use]
enum ControlFlow {
    Continue,
    Break,
}

impl<B> Encoder<B>
where
    B: Buf,
{
    // Round the accepted prefix up to a frame boundary. Once we insert a
    // control, start points past it so that a burst stays in FIFO order.
    // Cap rotations to give queued DATA a turn even under continuous pings.
    fn slot(&self) -> Option<(usize, Batch)> {
        let batch = self.batch?;
        if batch.controls >= MAX_BATCH_CONTROLS {
            return None;
        }
        let pos = self.buf.position() as usize;
        let skip = pos.saturating_sub(batch.start);
        let at = batch.start + ((skip + FULL_FRAME - 1) / FULL_FRAME) * FULL_FRAME;
        if at < self.buf.get_ref().len() {
            Some((at, batch))
        } else {
            None
        }
    }

    fn unset_frame(&mut self) -> ControlFlow {
        self.batch = None;
        // Clear internal buffer
        self.buf.set_position(0);
        self.buf.get_mut().clear();

        // The data frame has been written, so unset it
        match self.next.take() {
            Some(Next::Data(frame)) => {
                self.last_data_frame = Some(frame);
                debug_assert!(self.is_empty());
                ControlFlow::Break
            }
            Some(Next::Continuation(frame)) => {
                // Buffer the continuation frame, then try to write again
                let mut buf = limited_write_buf!(self);
                if let Some(continuation) = frame.encode(&mut buf) {
                    self.next = Some(Next::Continuation(continuation));
                }
                ControlFlow::Continue
            }
            None => ControlFlow::Break,
        }
    }

    fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
        // Ensure that we have enough capacity to accept the write.
        assert!(self.has_capacity());
        let span = tracing::trace_span!("FramedWrite::buffer", frame = ?item);
        let _e = span.enter();

        tracing::debug!(frame = ?item, "send");

        let copy = matches!(&item, Frame::Data(v)
            if v.payload().remaining() == FULL_PAYLOAD
            && self.batch_limit != 0);
        if !copy {
            self.batch = None;
        }

        match item {
            Frame::Data(mut v) => {
                // Ensure that the payload is not greater than the max frame.
                let len = v.payload().remaining();

                if len > self.max_frame_size() {
                    return Err(PayloadTooBig);
                }

                if copy {
                    if let Some(batch) = &mut self.batch {
                        batch.data_bytes += FULL_FRAME;
                    } else {
                        let buf = self.buf.get_mut();
                        // reserve() counts additional bytes after the entire prefix.
                        buf.reserve(self.batch_limit.min(FIRST_RESERVE_LIMIT) + CONTROL_RESERVE);
                        self.batch = Some(Batch {
                            start: buf.len(),
                            data_bytes: FULL_FRAME,
                            controls: 0,
                        });
                    }
                }

                if len >= self.chain_threshold && !copy {
                    let head = v.head();

                    // Encode the frame head to the buffer
                    head.encode(len, self.buf.get_mut());

                    if self.buf.get_ref().remaining() < self.chain_threshold {
                        let extra_bytes = self.chain_threshold - self.buf.remaining();
                        self.buf.get_mut().put(v.payload_mut().take(extra_bytes));
                    }

                    // Save the data frame
                    self.next = Some(Next::Data(v));
                } else {
                    v.encode_chunk(self.buf.get_mut());

                    // The chunk has been fully encoded, so there is no need to
                    // keep it around
                    assert_eq!(v.payload().remaining(), 0, "chunk not fully encoded");

                    // Save off the last frame...
                    self.last_data_frame = Some(v);
                }
            }
            Frame::Headers(v) => {
                let mut buf = limited_write_buf!(self);
                if let Some(continuation) = v.encode(&mut self.hpack, &mut buf) {
                    self.next = Some(Next::Continuation(continuation));
                }
            }
            Frame::PushPromise(v) => {
                let mut buf = limited_write_buf!(self);
                if let Some(continuation) = v.encode(&mut self.hpack, &mut buf) {
                    self.next = Some(Next::Continuation(continuation));
                }
            }
            Frame::Settings(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded settings");
            }
            Frame::GoAway(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded go_away");
            }
            Frame::Ping(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded ping");
            }
            Frame::WindowUpdate(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded window_update");
            }

            Frame::Priority(_) => {
                /*
                v.encode(self.buf.get_mut());
                tracing::trace!("encoded priority; rem={:?}", self.buf.remaining());
                */
                unimplemented!();
            }
            Frame::Reset(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded reset");
            }
        }

        Ok(())
    }

    fn has_capacity(&self) -> bool {
        if self.next.is_some() {
            return false;
        }
        if let Some(batch) = &self.batch {
            // Limit the turn of a bulk response while another request waits.
            let limit = if self.accept_pending {
                crate::WriteBatchSize::MIN
            } else {
                self.batch_limit
            };
            batch.data_bytes < limit
        } else {
            let buf = self.buf.get_ref();
            // With grouping disabled, retain the original writer readiness rule.
            // Otherwise keep a previous large DATA allocation out of this budget.
            let capacity = if self.batch_limit == 0 {
                buf.capacity()
            } else {
                DEFAULT_BUFFER_CAPACITY
            };
            capacity.saturating_sub(buf.len()) >= self.min_buffer_capacity
        }
    }

    fn is_empty(&self) -> bool {
        match self.next {
            Some(Next::Data(ref frame)) => !frame.payload().has_remaining(),
            _ => !self.buf.has_remaining(),
        }
    }
}

impl<B> Encoder<B> {
    fn max_frame_size(&self) -> usize {
        self.max_frame_size as usize
    }
}

impl<T, B> FramedWrite<T, B> {
    pub(crate) fn set_write_batch_size(&mut self, size: Option<crate::WriteBatchSize>) {
        // Round down so only whole encoded DATA frames consume the target.
        self.encoder.batch_limit = size.map_or(0, |size| size.get() / FULL_FRAME * FULL_FRAME);
    }

    pub(crate) fn set_accept_pending(&mut self, pending: bool) {
        self.encoder.accept_pending = pending;
    }

    /// Returns the max frame size that can be sent
    pub fn max_frame_size(&self) -> usize {
        self.encoder.max_frame_size()
    }

    /// Set the peer's max frame size.
    pub fn set_max_frame_size(&mut self, val: usize) {
        assert!(val <= frame::MAX_MAX_FRAME_SIZE as usize);
        self.encoder.max_frame_size = val as FrameSize;
    }

    /// Set the peer's header table size.
    pub fn set_header_table_size(&mut self, val: usize) {
        self.encoder.hpack.update_max_size(val);
    }

    /// Retrieve the last data frame that has been sent
    pub fn take_last_data_frame(&mut self) -> Option<frame::Data<B>> {
        self.encoder.last_data_frame.take()
    }

    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T: AsyncRead + Unpin, B> AsyncRead for FramedWrite<T, B> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

// We never project the Pin to `B`.
impl<T: Unpin, B> Unpin for FramedWrite<T, B> {}

#[cfg(feature = "unstable")]
mod unstable {
    use super::*;

    impl<T, B> FramedWrite<T, B> {
        pub fn get_ref(&self) -> &T {
            &self.inner
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::Arc;
    use std::task::{Wake, Waker};

    #[derive(Default)]
    struct Writer {
        budget: usize,
        writes: Vec<Vec<u8>>,
    }

    impl AsyncWrite for Writer {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            src: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.budget == 0 {
                return Poll::Pending;
            }
            let n = self.budget.min(src.len());
            self.budget -= n;
            self.writes.push(src[..n].to_vec());
            Poll::Ready(Ok(n))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct Noop;
    impl Wake for Noop {
        fn wake(self: Arc<Self>) {}
    }

    fn data(byte: u8) -> frame::Data<Bytes> {
        let mut frame = frame::Data::new(1.into(), Bytes::from(vec![byte; 16_384]));
        frame.set_end_stream(byte == 2);
        frame
    }

    fn pair() -> FramedWrite<Writer, Bytes> {
        let mut dst = FramedWrite::new(Writer::default());
        for n in 1..=2 {
            assert!(dst.has_capacity());
            dst.buffer(data(n).into()).unwrap();
            assert!(!dst
                .take_last_data_frame()
                .unwrap()
                .payload()
                .has_remaining());
        }
        assert!(!dst.has_capacity());
        dst
    }

    #[test]
    fn full_data_pair_uses_one_write() {
        let mut dst = pair();
        let waker = Waker::from(Arc::new(Noop));
        dst.inner.budget = usize::MAX;
        assert!(matches!(
            dst.flush(&mut Context::from_waker(&waker)),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(dst.inner.writes.len(), 1);
        assert_eq!(dst.inner.writes[0].len(), 2 * FULL_FRAME);
        assert!(!dst.can_preempt());
    }

    #[test]
    fn control_waits_only_for_started_data() {
        let waker = Waker::from(Arc::new(Noop));
        let mut cx = Context::from_waker(&waker);
        for accepted in [0, 1, 8, 9, 17, FULL_FRAME - 1, FULL_FRAME] {
            let mut dst = pair();
            dst.inner.budget = accepted;
            assert!(dst.flush(&mut cx).is_pending());
            assert!(dst.can_preempt());
            let mut expected = BytesMut::new();
            if accepted > 0 {
                data(1).encode_chunk(&mut expected);
            }
            for n in 0..4 {
                dst.buffer_control(frame::Ping::pong([n; 8]).into())
                    .unwrap();
                frame::Ping::pong([n; 8]).encode(&mut expected);
            }
            assert!(!dst.can_preempt());
            if accepted == 0 {
                data(1).encode_chunk(&mut expected);
            }
            data(2).encode_chunk(&mut expected);
            dst.inner.budget = usize::MAX;
            assert!(matches!(dst.flush(&mut cx), Poll::Ready(Ok(()))));
            assert_eq!(&dst.inner.writes.concat()[..], &expected[..]);
        }
    }

    #[test]
    fn fragmented_data_keeps_an_earlier_frame_and_an_inserted_pong_in_order() {
        let mut dst = FramedWrite::new(Writer::default());
        let mut expected = BytesMut::new();
        let first = frame::Ping::new([1; 8]);
        first.encode(&mut expected);
        dst.buffer(frame::Ping::new([1; 8]).into()).unwrap();
        frame::Ping::pong([2; 8]).encode(&mut expected);
        for n in 1..=2 {
            let payload = Bytes::from(vec![n; 17]).chain(Bytes::from(vec![n; 16_384 - 17]));
            let mut item = frame::Data::new(1.into(), payload);
            item.set_end_stream(n == 2);
            dst.buffer(item.into()).unwrap();
            assert_eq!(dst.take_last_data_frame().unwrap().payload().remaining(), 0);
            data(n).encode_chunk(&mut expected);
        }
        let waker = Waker::from(Arc::new(Noop));
        let mut cx = Context::from_waker(&waker);
        dst.inner.budget = 7;
        assert!(dst.flush(&mut cx).is_pending());
        dst.buffer_control(frame::Ping::pong([2; 8]).into())
            .unwrap();
        dst.inner.budget = usize::MAX;
        assert!(matches!(dst.flush(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(&dst.inner.writes.concat()[..], &expected[..]);
    }

    #[test]
    fn control_cannot_split_last_data_frame() {
        let waker = Waker::from(Arc::new(Noop));
        let mut dst = pair();
        dst.inner.budget = FULL_FRAME + 1;
        assert!(dst.flush(&mut Context::from_waker(&waker)).is_pending());
        assert!(!dst.can_preempt());
    }

    #[test]
    fn validates_encoded_batch_size() {
        use crate::WriteBatchSize;
        assert_eq!(WriteBatchSize::default().get(), 2 * FULL_FRAME);
        for bytes in [
            0,
            1,
            WriteBatchSize::MIN - 1,
            isize::MAX as usize + 1,
            usize::MAX,
        ] {
            assert_eq!(
                WriteBatchSize::new(bytes).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        for bytes in [WriteBatchSize::MIN, 4 * FULL_FRAME - 1, isize::MAX as usize] {
            assert_eq!(WriteBatchSize::new(bytes).unwrap().get(), bytes);
        }
    }

    #[test]
    fn batch_target_counts_only_complete_frames() {
        let waker = Waker::from(Arc::new(Noop));
        let mut cx = Context::from_waker(&waker);
        for target in [
            2 * FULL_FRAME,
            3 * FULL_FRAME - 1,
            4 * FULL_FRAME,
            8 * FULL_FRAME,
            16 * FULL_FRAME,
        ] {
            let mut dst = FramedWrite::new(Writer::default());
            dst.set_write_batch_size(Some(crate::WriteBatchSize::new(target).unwrap()));
            let frames = target / FULL_FRAME;
            for _ in 0..frames {
                assert!(dst.has_capacity());
                dst.buffer(frame::Data::new(1.into(), Bytes::from(vec![7; 16_384])).into())
                    .unwrap();
                assert_eq!(dst.take_last_data_frame().unwrap().payload().remaining(), 0);
            }
            assert!(!dst.has_capacity());
            dst.inner.budget = usize::MAX;
            assert!(matches!(dst.flush(&mut cx), Poll::Ready(Ok(()))));
            assert_eq!(dst.inner.writes.len(), 1);
            assert_eq!(dst.inner.writes[0].len(), frames * FULL_FRAME);
            assert!(dst.has_capacity());
        }
    }

    #[test]
    fn disable_and_large_targets_allocate_lazily() {
        let mut dst = FramedWrite::new(Writer::default());
        dst.set_write_batch_size(None);
        dst.buffer(data(1).into()).unwrap();
        assert!(!dst.has_capacity());
        assert!(!dst.can_preempt());
        assert!(dst.take_last_data_frame().is_none());

        let mut dst = FramedWrite::new(Writer::default());
        let initial = dst.encoder.buf.get_ref().capacity();
        dst.set_write_batch_size(Some(
            crate::WriteBatchSize::new(isize::MAX as usize).unwrap(),
        ));
        dst.buffer(frame::Data::new(1.into(), Bytes::from_static(b"tiny")).into())
            .unwrap();
        assert_eq!(dst.encoder.buf.get_ref().capacity(), initial);
        dst.take_last_data_frame().unwrap();
        dst.buffer(data(1).into()).unwrap();
        assert!(dst.encoder.buf.get_ref().capacity() < 16 * FULL_FRAME);
    }

    #[test]
    fn larger_batch_resumes_after_a_control_and_an_accept() {
        let waker = Waker::from(Arc::new(Noop));
        let mut cx = Context::from_waker(&waker);
        let mut dst = FramedWrite::new(Writer::default());
        dst.set_write_batch_size(Some(crate::WriteBatchSize::new(8 * FULL_FRAME).unwrap()));
        dst.set_accept_pending(true);
        for _ in 0..2 {
            dst.buffer(data(1).into()).unwrap();
            dst.take_last_data_frame().unwrap();
        }
        assert!(!dst.has_capacity());
        dst.inner.budget = usize::MAX;
        assert!(matches!(dst.flush(&mut cx), Poll::Ready(Ok(()))));
        dst.set_accept_pending(false);
        dst.inner.writes.clear();
        let mut expected = BytesMut::new();
        for i in 3..11 {
            dst.buffer(data(i).into()).unwrap();
            dst.take_last_data_frame().unwrap();
            data(i).encode_chunk(&mut expected);
            if i == 8 {
                frame::Ping::pong([9; 8]).encode(&mut expected);
            }
        }
        assert!(!dst.has_capacity());
        dst.inner.budget = 5 * FULL_FRAME + 7;
        assert!(dst.flush(&mut cx).is_pending());
        dst.buffer_control(frame::Ping::pong([9; 8]).into())
            .unwrap();
        dst.inner.budget = usize::MAX;
        assert!(matches!(dst.flush(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(&dst.inner.writes.concat()[..], &expected[..]);
    }

    #[test]
    fn prefix_and_inserted_controls_do_not_consume_data_target() {
        let waker = Waker::from(Arc::new(Noop));
        let mut cx = Context::from_waker(&waker);
        for (prefix, controls) in [(256, 0), (257, 0), (1024, 0), (256, 4), (257, 4), (1024, 4)] {
            let mut dst = FramedWrite::new(Writer::default());
            dst.set_write_batch_size(Some(crate::WriteBatchSize::new(4 * FULL_FRAME).unwrap()));
            let mut expected = BytesMut::new();
            let bytes = Bytes::from(vec![0; prefix - frame::HEADER_LEN]);
            frame::Data::new(1.into(), bytes.clone()).encode_chunk(&mut expected);
            dst.buffer(frame::Data::new(1.into(), bytes).into())
                .unwrap();
            dst.take_last_data_frame().unwrap();
            dst.buffer(data(3).into()).unwrap();
            dst.take_last_data_frame().unwrap();
            let capacity = dst.encoder.buf.get_ref().capacity();
            for n in 0..controls {
                dst.buffer_control(frame::Ping::pong([n; 8]).into())
                    .unwrap();
                frame::Ping::pong([n; 8]).encode(&mut expected);
            }
            assert_eq!(dst.can_preempt(), controls == 0);
            data(3).encode_chunk(&mut expected);
            for n in 4..=6 {
                assert!(dst.has_capacity(), "prefix={prefix}, next={n}");
                dst.buffer(data(n).into()).unwrap();
                dst.take_last_data_frame().unwrap();
                data(n).encode_chunk(&mut expected);
            }
            assert!(!dst.has_capacity());
            assert_eq!(dst.encoder.buf.get_ref().capacity(), capacity);
            dst.inner.budget = usize::MAX;
            assert!(matches!(dst.flush(&mut cx), Poll::Ready(Ok(()))));
            assert_eq!(dst.inner.writes, [expected.as_ref()]);
        }
    }

    #[test]
    fn disabled_uses_allocated_capacity_after_growth() {
        let mut dst: FramedWrite<_, Bytes> = FramedWrite::new(Writer::default());
        dst.set_write_batch_size(None);
        dst.encoder
            .buf
            .get_mut()
            .reserve(4 * DEFAULT_BUFFER_CAPACITY);
        loop {
            let buf = dst.encoder.buf.get_ref();
            let room = buf.capacity() - buf.len();
            assert_eq!(dst.has_capacity(), room >= dst.encoder.min_buffer_capacity);
            if !dst.has_capacity() {
                break;
            }
            dst.buffer(frame::Ping::pong([0; 8]).into()).unwrap();
        }
        assert!(!dst.can_preempt());
    }

    #[test]
    fn only_protocol_default_payloads_are_grouped() {
        let size = frame::DEFAULT_MAX_FRAME_SIZE as usize;
        for len in [size - 1, size, size + 1, 2 * size] {
            let mut dst = FramedWrite::new(Writer::default());
            dst.set_max_frame_size(2 * size);
            dst.buffer(frame::Data::new(1.into(), Bytes::from(vec![1; len])).into())
                .unwrap();
            assert_eq!(dst.has_capacity(), len == size);
            assert_eq!(dst.can_preempt(), len == size);
        }
    }
}
