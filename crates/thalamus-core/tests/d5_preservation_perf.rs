//! Managed ordinary HTTP traffic exercises the production envelope producer and
//! its leased-store publication over different real history sizes.
#[path = "support/d5_alloc_probe.rs"]
pub mod d5_alloc_probe;

#[tokio::test]
async fn d5_real_normal_feature_keeps_identical_envelope_segments_across_histories() {
    let _serial = d5_alloc_probe::SERIAL.lock().await;
    let mut segments = Vec::new();
    for messages in [3, 65, 1025] {
        let workload = d5_alloc_probe::Workload::new(messages).await;
        let start = std::time::Instant::now();
        let envelope = workload.run().await;
        eprintln!(
            "normal envelope: messages={messages} body_bytes={} elapsed_us={}",
            workload.body_len(),
            start.elapsed().as_micros()
        );
        segments.push((
            envelope.system_bytes,
            envelope.tools_bytes,
            envelope.tool_surface,
            envelope.guidance_surface,
            envelope.system_surface,
            envelope.geometry,
            envelope.model,
            envelope.profile,
        ));
    }
    assert_eq!(segments[0], segments[1]);
    assert_eq!(segments[1], segments[2]);
}
