//! Deterministic writer for frame grouping, short writes and failures.
use crate::codec::framed_write::FramedWrite;
use crate::frame::{Data, StreamId};
use bytes::Bytes;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::AsyncWrite;

#[derive(Default)]
pub(crate) struct Output {
    pub(crate) bytes: Vec<u8>,
    pub(crate) writes: usize,
    pub(crate) flushes: usize,
    pub(crate) pending: usize,
    pub(crate) shutdown: bool,
    pub(crate) limit: Option<usize>,
    pub(crate) pend_next: bool,
    pub(crate) failure: Option<io::ErrorKind>,
    pub(crate) zero: bool,
}
impl AsyncWrite for Output {
    fn is_write_vectored(&self) -> bool {
        true
    }
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[io::IoSlice::new(bytes)])
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.pend_next {
            self.pend_next = false;
            self.pending += 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.pend_next = self.limit.is_some();
        if !self.bytes.is_empty() {
            if let Some(kind) = self.failure {
                return Poll::Ready(Err(kind.into()));
            }
            if self.zero {
                return Poll::Ready(Ok(0));
            }
        }
        let mut left = self.limit.unwrap_or(usize::MAX);
        let mut n = 0;
        for buf in bufs {
            let take = left.min(buf.len());
            self.bytes.extend_from_slice(&buf[..take]);
            left -= take;
            n += take;
            if left == 0 {
                break;
            }
        }
        self.writes += 1;
        Poll::Ready(Ok(n))
    }
    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.flushes += 1;
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.shutdown = true;
        Poll::Ready(Ok(()))
    }
}
pub(crate) fn data(value: u8, len: usize, end: bool) -> Data<Bytes> {
    let mut data = Data::new(StreamId::from(1), Bytes::from(vec![value; len]));
    data.set_end_stream(end);
    data
}
pub(crate) async fn send(
    writer: &mut FramedWrite<Output, Bytes>,
    value: u8,
    len: usize,
    end: bool,
) -> io::Result<()> {
    std::future::poll_fn(|cx| writer.poll_ready(cx)).await?;
    writer.take_last_data_frame();
    writer.buffer(data(value, len, end).into()).unwrap();
    writer.take_last_data_frame();
    Ok(())
}
pub(crate) fn expected_data(value: u8, len: usize, end: bool) -> Vec<u8> {
    let mut out = vec![
        (len >> 16) as u8,
        (len >> 8) as u8,
        len as u8,
        0,
        u8::from(end),
        0,
        0,
        0,
        1,
    ];
    out.extend(vec![value; len]);
    out
}
