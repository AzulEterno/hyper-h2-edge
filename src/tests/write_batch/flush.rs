//! Preserve transport flush boundaries when DATA batches fill and at shutdown.
use super::support::common::*;
use crate::codec::framed_write::FramedWrite;
use crate::WriteBatchSize;
#[tokio::test]
async fn readiness_and_final_flush_boundaries() {
    for target in [None, Some(131144)] {
        let mut writer = FramedWrite::new(Output::default());
        writer.set_write_batch_size(target.map(|n| WriteBatchSize::new(n).unwrap()));
        for v in 1..=9 {
            send(&mut writer, v, 16384, v == 9).await.unwrap();
        }
        println!(
            "target={target:?} readiness_flushes={}",
            writer.inner.flushes
        );
        assert_eq!(writer.inner.flushes, if target.is_none() { 8 } else { 1 });
        let prior = writer.inner.flushes;
        std::future::poll_fn(|cx| writer.flush(cx)).await.unwrap();
        assert_eq!(writer.inner.flushes, prior + 1);
        let bytes: Vec<_> = (1..=9)
            .flat_map(|v| expected_data(v, 16384, v == 9))
            .collect();
        assert_eq!(writer.inner.bytes, bytes);
        std::future::poll_fn(|cx| writer.shutdown(cx))
            .await
            .unwrap();
        assert!(writer.inner.shutdown);
        assert_eq!(writer.inner.flushes, prior + 2);
    }
}
