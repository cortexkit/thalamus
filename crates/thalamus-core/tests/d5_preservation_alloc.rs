//! Allocation control at the actual managed normal-envelope work, not a buffer
//! proxy or a parser allowlist. All histories traverse real HTTP and store gates.
#[path = "support/d5_alloc_probe.rs"]
pub mod d5_alloc_probe;

#[global_allocator]
static ALLOCATOR: d5_alloc_probe::Allocator = d5_alloc_probe::Allocator;

#[tokio::test]
async fn d5_normal_publication_allocations_do_not_scale_with_history() {
    let _serial = d5_alloc_probe::SERIAL.lock().await;
    let mut samples = Vec::new();
    for messages in [3, 65, 1025] {
        let workload = d5_alloc_probe::Workload::new(messages).await;
        let measurement = d5_alloc_probe::Measurement::start();
        let _envelope = workload.run().await;
        let sample = measurement.finish();
        eprintln!(
            "normal allocation: messages={messages} body_bytes={} sample={sample:?}",
            workload.body_len()
        );
        assert!(
            sample.bytes > 0 && sample.allocations > 0,
            "production attribution must execute"
        );
        assert!(
            !sample.value_parse,
            "full serde Value parse observed inside normal production work"
        );
        samples.push(sample);
    }
    assert_eq!(
        samples[0], samples[1],
        "ordinary feature allocations grew with history"
    );
    assert_eq!(
        samples[1], samples[2],
        "ordinary feature allocations grew with history"
    );
}
