//! No large allocation during handshake; disabled output keeps its original path.
use crate::codec::framed_write::batch_tests::support::common::*;
use crate::codec::framed_write::{FramedWrite, DEFAULT_BUFFER_CAPACITY};
use crate::WriteBatchSize;
#[tokio::test]
async fn lazy_allocation_grouping_and_validated_bounds() {
    assert!(WriteBatchSize::new(WriteBatchSize::MIN - 1).is_err());
    assert!(WriteBatchSize::new(usize::MAX).is_err());
    assert_eq!(
        WriteBatchSize::new(isize::MAX as usize).unwrap().get(),
        isize::MAX as usize
    );
    for (target, writes) in [(None, 9), (Some(WriteBatchSize::MIN), 5), (Some(131144), 2)] {
        let mut writer = FramedWrite::new(Output::default());
        writer.set_write_batch_size(target.map(|n| WriteBatchSize::new(n).unwrap()));
        for _ in 0..2048 {
            std::future::poll_fn(|cx| writer.poll_ready(cx))
                .await
                .unwrap();
            writer
                .buffer(crate::frame::Settings::default().into())
                .unwrap();
        }
        std::future::poll_fn(|cx| writer.flush(cx)).await.unwrap();
        assert_eq!(
            writer.encoder.buf.get_ref().capacity(),
            DEFAULT_BUFFER_CAPACITY
        );
        writer
            .buffer(crate::frame::Settings::default().into())
            .unwrap();
        std::future::poll_fn(|cx| writer.flush(cx)).await.unwrap();
        send(&mut writer, 0, 0, false).await.unwrap();
        std::future::poll_fn(|cx| writer.flush(cx)).await.unwrap();
        assert_eq!(
            writer.encoder.buf.get_ref().capacity(),
            DEFAULT_BUFFER_CAPACITY
        );
        send(&mut writer, 7, 4096, true).await.unwrap();
        std::future::poll_fn(|cx| writer.flush(cx)).await.unwrap();
        writer.take_last_data_frame();
        assert_eq!(
            writer.encoder.buf.get_ref().capacity(),
            DEFAULT_BUFFER_CAPACITY
        );
        writer.inner.bytes.clear();
        writer.inner.writes = 0;
        let mut expected = Vec::new();
        for value in 1..=9 {
            send(&mut writer, value, 16384, value == 9).await.unwrap();
            expected.extend(expected_data(value, 16384, value == 9));
        }
        std::future::poll_fn(|cx| writer.shutdown(cx))
            .await
            .unwrap();
        assert_eq!(writer.inner.bytes, expected);
        assert_eq!(writer.inner.writes, writes);
        assert!(writer.inner.shutdown);
        if let Some(n) = target {
            assert!(writer.encoder.buf.get_ref().capacity() >= n);
        }
    }
}
