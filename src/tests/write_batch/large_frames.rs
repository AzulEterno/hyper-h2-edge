//! Large peer frames retain chaining; headers beyond the DATA target still flush.
use crate::codec::framed_write::batch_tests::support::common::*;
use crate::codec::framed_write::FramedWrite;
use crate::{
    frame::{Frame, Headers, Pseudo, StreamId},
    WriteBatchSize,
};
use http::{HeaderMap, HeaderValue, StatusCode};
#[tokio::test]
async fn larger_peer_frames_and_header_continuations_keep_order() {
    for frame_limit in [16384, 65536] {
        let mut writer = FramedWrite::new(Output::default());
        writer.set_write_batch_size(Some(WriteBatchSize::new(WriteBatchSize::MIN).unwrap()));
        writer.set_max_frame_size(frame_limit);
        let mut fields = HeaderMap::new();
        fields.insert(
            "x-large",
            HeaderValue::from_str(&"abcdefgh0123456789".repeat(12000)).unwrap(),
        );
        writer
            .buffer(Frame::Headers(Headers::new(
                StreamId::from(1),
                Pseudo::response(StatusCode::OK),
                fields,
            )))
            .unwrap();
        std::future::poll_fn(|cx| writer.flush(cx)).await.unwrap();
        let mut offset = 0;
        let mut count = 0;
        while offset < writer.inner.bytes.len() {
            let head = &writer.inner.bytes[offset..offset + 9];
            let len =
                (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
            assert!(len <= frame_limit);
            assert_eq!(head[3], if count == 0 { 1 } else { 9 });
            offset += 9 + len;
            count += 1;
            assert_eq!(head[4] & 4 != 0, offset == writer.inner.bytes.len());
        }
        assert!(count > 1);
        writer.inner.bytes.clear();
        send(&mut writer, 71, frame_limit, true).await.unwrap();
        if frame_limit > 16384 {
            assert!(writer.encoder.next.is_some());
        }
        std::future::poll_fn(|cx| writer.flush(cx)).await.unwrap();
        assert_eq!(writer.inner.bytes, expected_data(71, frame_limit, true));
    }
}
