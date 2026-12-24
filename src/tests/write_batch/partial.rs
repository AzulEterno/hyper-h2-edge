//! Retry, byte order, terminal errors and shutdown under short vectored writes.
use crate::codec::framed_write::batch_tests::support::common::*;
use crate::codec::framed_write::FramedWrite;
use crate::WriteBatchSize;
use std::io;
#[tokio::test]
async fn partial_pending_zero_and_failure_preserve_output_contract() {
    for target in [WriteBatchSize::MIN, 65572, 131144] {
        for fault in 0..3 {
            let output = Output {
                limit: Some(17),
                zero: fault == 1,
                failure: (fault == 2).then_some(io::ErrorKind::BrokenPipe),
                ..Default::default()
            };
            let mut writer = FramedWrite::new(output);
            writer.set_write_batch_size(Some(WriteBatchSize::new(target).unwrap()));
            let result = async {
                for value in 1..=9 {
                    send(&mut writer, value, 16384, value == 9).await?;
                }
                std::future::poll_fn(|cx| writer.shutdown(cx)).await
            }
            .await;
            if fault == 0 {
                result.unwrap();
                assert!(writer.inner.pending > 8000);
                assert!(writer.inner.shutdown);
                let expected: Vec<_> = (1..=9)
                    .flat_map(|v| expected_data(v, 16384, v == 9))
                    .collect();
                assert_eq!(writer.inner.bytes, expected);
            } else {
                assert_eq!(
                    result.unwrap_err().kind(),
                    if fault == 1 {
                        io::ErrorKind::WriteZero
                    } else {
                        io::ErrorKind::BrokenPipe
                    }
                );
                assert!(!writer.inner.shutdown);
            }
        }
    }
}
