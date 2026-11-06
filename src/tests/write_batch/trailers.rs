//! Codec regressions from hyperium/h2#980.
use super::*;
use crate::frame::{Data, Headers, StreamId};
use bytes::Bytes;
use http::HeaderMap;
use std::sync::Arc;
use std::task::{Wake, Waker};

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn noop_waker() -> Waker {
    Waker::from(Arc::new(NoopWake))
}

/// Records each write call as one entry; reports vectored support.
#[derive(Default)]
struct RecordingIo {
    writes: Vec<Vec<u8>>,
    max_per_write: Option<usize>,
}

impl AsyncWrite for RecordingIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = self
            .max_per_write
            .map_or(buf.len(), |max| buf.len().min(max));
        self.writes.push(buf[..n].to_vec());
        Poll::Ready(Ok(n))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut write = Vec::new();
        for buf in bufs {
            write.extend_from_slice(buf);
        }
        if let Some(max) = self.max_per_write {
            write.truncate(max);
        }
        let n = write.len();
        self.writes.push(write);
        Poll::Ready(Ok(n))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn trailers(stream: u32) -> Headers {
    let mut fields = HeaderMap::new();
    fields.insert("grpc-status", "0".parse().unwrap());
    Headers::trailers(StreamId::from(stream), fields)
}

fn flush(write: &mut FramedWrite<RecordingIo, Bytes>) {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(write.flush(&mut cx).is_ready());
}

/// The bytes one frame encodes to when buffered on its own.
fn alone(frames: Vec<Frame<Bytes>>) -> Vec<u8> {
    let mut write = FramedWrite::new(RecordingIo::default());
    for frame in frames {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(write.poll_ready(&mut cx).is_ready());
        write.buffer(frame).unwrap();
    }
    flush(&mut write);
    write.inner.writes.concat()
}

#[test]
fn headers_after_a_chained_data_frame_share_its_write() {
    let payload = Bytes::from(vec![7_u8; 1_000]);
    let mut write = FramedWrite::new(RecordingIo::default());
    write
        .buffer(Data::new(StreamId::from(1), payload.clone()).into())
        .unwrap();
    // The chained payload blocks ordinary buffering ...
    assert!(!write.has_capacity());
    // ... but a HEADERS frame may follow it in the same write.
    assert!(write.can_buffer_headers_after_data());
    write.buffer_headers_after_data(trailers(1));
    assert!(!write.can_buffer_headers_after_data());
    flush(&mut write);

    assert_eq!(
        write.inner.writes.len(),
        1,
        "one write for data and trailers"
    );
    // Byte-identical to writing the two frames in order separately.
    let expected = alone(vec![
        Data::new(StreamId::from(1), payload).into(),
        trailers(1).into(),
    ]);
    assert_eq!(write.inner.writes[0], expected);
    assert!(write.has_capacity());
    assert!(write.take_last_data_frame().is_some());
}

#[test]
fn partial_writes_drain_data_before_the_queued_headers() {
    let payload = Bytes::from((0..4_000_u32).map(|i| i as u8).collect::<Vec<_>>());
    let mut write = FramedWrite::new(RecordingIo {
        max_per_write: Some(333),
        ..RecordingIo::default()
    });
    write
        .buffer(Data::new(StreamId::from(3), payload.clone()).into())
        .unwrap();
    write.buffer_headers_after_data(trailers(3));
    flush(&mut write);

    let expected = alone(vec![
        Data::new(StreamId::from(3), payload).into(),
        trailers(3).into(),
    ]);
    assert_eq!(write.inner.writes.concat(), expected);
    assert!(write.has_capacity());
}

#[test]
fn headers_cannot_follow_unchained_or_absent_data() {
    let mut write = FramedWrite::<_, Bytes>::new(RecordingIo::default());
    assert!(!write.can_buffer_headers_after_data());
    // A small payload is copied, not chained, so ordinary buffering applies.
    write
        .buffer(Data::new(StreamId::from(1), Bytes::from_static(b"small")).into())
        .unwrap();
    assert!(write.has_capacity());
    assert!(!write.can_buffer_headers_after_data());
}

#[test]
fn large_trailer_continuations_follow_data_with_active_batching_and_partial_writes() {
    for target in [None, Some(crate::WriteBatchSize::MIN)] {
        let mut write = FramedWrite::new(RecordingIo {
            max_per_write: Some(333),
            ..RecordingIo::default()
        });
        write.set_write_batch_size(target.map(|n| crate::WriteBatchSize::new(n).unwrap()));
        // Activate optional batching first, so its capacity policy participates.
        write
            .buffer(Data::new(StreamId::from(1), Bytes::from(vec![1; 16384])).into())
            .unwrap();
        flush(&mut write);
        write.inner.writes.clear();
        let payload = Bytes::from(vec![7; 1000]);
        let mut fields = HeaderMap::new();
        fields.insert(
            "x-large",
            "abcdefgh0123456789".repeat(12000).parse().unwrap(),
        );
        let headers = Headers::trailers(StreamId::from(1), fields.clone());
        let expected = alone(vec![
            Data::new(StreamId::from(1), payload.clone()).into(),
            Headers::trailers(StreamId::from(1), fields).into(),
        ]);
        write
            .buffer(Data::new(StreamId::from(1), payload).into())
            .unwrap();
        assert!(write.can_buffer_headers_after_data());
        write.buffer_headers_after_data(headers);
        assert!(write.encoder.tail_continuation.is_some());
        flush(&mut write);
        assert_eq!(write.inner.writes.concat(), expected);
        assert!(write.encoder.tail_continuation.is_none());
        assert!(write.has_capacity());
    }
}
