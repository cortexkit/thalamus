//! Component costs use the real core APIs; cache-hit cost is the byte-comparison
//! primitive only, not a substitute for the lane's complete replay latency.
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{json, Value};
use std::{
    hint::black_box,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};
use thalamus_core::{
    mid::cc_step_state::{CompletionOutcome, Scope, ServedMessage, StepLedger},
    transform::{CompletionHandle, CompletionObserver},
};

fn distribution(mut samples: Vec<u64>) -> Value {
    samples.sort_unstable();
    let count = samples.len();
    json!({"count":count, "p50_ns":samples[(count * 50).div_ceil(100) - 1],
           "p99_ns":samples[(count * 99).div_ceil(100) - 1]})
}

struct Finished(Arc<AtomicBool>);
impl CompletionObserver for Finished {
    fn after_headers(&mut self, _: u16, _: &[(String, String)]) {}
    fn finish(&mut self, clean: bool) {
        self.0.store(clean, Ordering::SeqCst);
    }
}

pub fn build_mode() -> Result<&'static str, &'static str> {
    if cfg!(debug_assertions) {
        Err("costs require a release build")
    } else {
        Ok("release")
    }
}

pub async fn report() {
    let pairs: Vec<Value> = serde_json::from_str(include_str!("../fixtures/paired.json")).unwrap();
    let bytes: Vec<_> = pairs
        .iter()
        .map(|p| p["served"].as_str().unwrap().to_owned())
        .collect();
    let mut cold = Vec::new();
    for (pair, bytes) in pairs.iter().zip(&bytes) {
        let start = Instant::now();
        black_box(ServedMessage::digest_for(
            pair["mid"].as_str().unwrap(),
            black_box(bytes.as_bytes()),
        ));
        cold.push(start.elapsed().as_nanos() as u64);
    }
    let cached = bytes.clone();
    let mut warm = Vec::new();
    for _ in 0..200 {
        for (loaded, cached) in bytes.iter().zip(&cached) {
            let start = Instant::now();
            assert!(black_box(loaded.as_bytes()) == black_box(cached.as_bytes()));
            warm.push(start.elapsed().as_nanos() as u64);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let descriptor = StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: "thalamus".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.path().join("store.db").to_string_lossy().into_owned(),
        },
    };
    let ledger = StepLedger::open(&descriptor).unwrap();
    let scope = Scope {
        project: "/probe".into(),
        conversation_key: "probe".into(),
        epoch: 0,
    };
    let mut insert = Vec::new();
    let mut terminal = Vec::new();
    for n in 0..200 {
        let actor = ledger.actor(&scope).await.unwrap();
        let request = format!("probe-{n}");
        let start = Instant::now();
        actor.open_completion(&request, "probe-boot", 0).unwrap();
        insert.push(start.elapsed().as_nanos() as u64);
        drop(actor);
        let start = Instant::now();
        assert!(ledger
            .finish_completion(&scope, &request, CompletionOutcome::Clean)
            .unwrap());
        terminal.push(start.elapsed().as_nanos() as u64);
    }
    let mut detector = Vec::new();
    let frame = b"event: message_delta\ndata: {}\n\nevent: message_stop\ndata: {}\n\n";
    for _ in 0..200 {
        let finished = Arc::new(AtomicBool::new(false));
        let start = Instant::now();
        let mut observer = thalamus_core::proxy::observe_completion(
            CompletionHandle(Box::new(Finished(Arc::clone(&finished)))),
            "probe".into(),
        );
        observer
            .0
            .after_headers(200, &[("content-type".into(), "text/event-stream".into())]);
        for part in frame.chunks(7) {
            observer.0.record_delivery(black_box(part));
        }
        observer.0.finish(true);
        detector.push(start.elapsed().as_nanos() as u64);
        assert!(finished.load(Ordering::SeqCst));
    }
    println!(
        "{}",
        json!({"build_mode":build_mode().unwrap(), "fixture_messages":bytes.len(),
        "fixture_served_bytes":bytes.iter().map(String::len).sum::<usize>(),
        "scope":"component_microbench_not_full_lane_cache_or_gateway_latency",
        "cold_process_digest_per_message":distribution(cold),
        "warm_process_equal_bytes_per_message":distribution(warm),
        "completion_row_insert":distribution(insert), "completion_row_terminal":distribution(terminal),
        "detector_identity_sse_split_frames":distribution(detector)})
    );
}

#[cfg(test)]
mod tests {
    #[test]
    fn debug_cost_measurements_are_refused() {
        if cfg!(debug_assertions) {
            assert_eq!(super::build_mode(), Err("costs require a release build"));
        } else {
            assert_eq!(super::build_mode(), Ok("release"));
        }
    }
}
