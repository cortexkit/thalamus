//! Managed ordinary HTTP traffic exercises the production envelope producer and
//! its leased-store publication over different real history sizes.
#[path = "support/d5_alloc_probe.rs"]
pub mod d5_alloc_probe;

#[global_allocator]
static ALLOCATOR: d5_alloc_probe::Allocator = d5_alloc_probe::Allocator;

/// Attribution covers the synchronous admitted normal-publication span. Parsing
/// uses stack evidence; arbitrary async prefixes, other threads and RSS are outside
/// this measurement.
#[tokio::test]
async fn d5_perf_no_added_full_body_parse() {
    let _serial = d5_alloc_probe::SERIAL.lock().await;
    let mut samples = Vec::new();
    let mut envelopes = Vec::new();
    for messages in [3, 65, 1025] {
        let workload = d5_alloc_probe::Workload::new(messages).await;
        let measurement = d5_alloc_probe::Measurement::start();
        let envelope = workload.run().await;
        let sample = measurement.finish();
        assert!(
            sample.bytes > 0 && sample.allocations > 0,
            "attribution must reach production work"
        );
        assert!(
            !sample.value_parse,
            "direct serde Value history parse reached normal publication: {sample:?}"
        );
        samples.push(sample);
        envelopes.push((
            envelope.system_bytes,
            envelope.tools_bytes,
            envelope.system_surface,
            envelope.tool_surface,
            envelope.guidance_surface,
            envelope.model,
            envelope.profile,
            envelope.geometry,
        ));
    }
    assert_eq!(samples[0], samples[1]);
    assert_eq!(samples[1], samples[2]);
    assert_eq!(envelopes[0], envelopes[1]);
    assert_eq!(envelopes[1], envelopes[2]);
}

#[tokio::test]
async fn d5_perf_scope_queue_cancellation_accounting() {
    use std::future::Future;
    let _serial = d5_alloc_probe::SERIAL.lock().await;
    let gate = thalamus_core::d5_admission::ScopeAdmissionGate::default();
    let active = gate.acquire().await.unwrap();
    let mut queued = Box::pin(gate.acquire());
    std::future::poll_fn(|cx| {
        assert!(queued.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert!(matches!(
        gate.acquire().await,
        Err(thalamus_core::d5_admission::AdmissionError::Saturated)
    ));
    drop(queued);
    let mut next = Box::pin(gate.acquire());
    std::future::poll_fn(|cx| {
        assert!(next.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(active);
    drop(next.await.unwrap());
    assert!(gate.acquire().await.is_ok());
}

#[tokio::test]
async fn d5_perf_durable_job_saturation_preserves_unsent_http() {
    let _serial = d5_alloc_probe::SERIAL.lock().await;
    let workload = d5_alloc_probe::Workload::new(65).await;
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let running = workload
        .runtime
        .jobs()
        .submit(move || {
            started_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.await.unwrap();
    let reserved = workload.runtime.jobs().try_reserve().unwrap();
    assert!(workload.runtime.jobs().try_reserve().is_err());
    workload.refused_without_publication().await;
    assert!(workload.no_envelope_published());
    finish_tx.send(()).unwrap();
    running.await.unwrap();
    drop(reserved);
    workload.run().await;
}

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

#[tokio::test]
async fn d5_perf_scripted_capacity_rejects_a_different_actual_subject() {
    let _serial = d5_alloc_probe::SERIAL.lock().await;
    let workload = d5_alloc_probe::Workload::new(3).await;
    workload
        .assert_scripted_capacity_rejects_changed_body()
        .await;
}
