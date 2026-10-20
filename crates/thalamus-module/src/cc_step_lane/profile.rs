//! Opt-in, request-scoped phase measurements for private replay. Only counts and
//! durations are logged; neither request bytes nor conversation identities are logged.

use std::cell::RefCell;
use std::future::Future;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

pub(crate) const INGEST: usize = 0;
pub(crate) const LEDGER: usize = 1;
pub(crate) const VIEWS: usize = 2;
pub(crate) const RENDER: usize = 3;
pub(crate) const OUTBOUND: usize = 4;
pub(crate) const OTHER: usize = 5;
pub(crate) const FINGERPRINT: usize = 6;
pub(crate) const MID: usize = 7;
pub(crate) const ADMISSION: usize = 8;
pub(crate) const MC_WAIT: usize = 9;
const LABELS: [&str; 10] = [
    "ingest",
    "ledger",
    "view_apply",
    "render",
    "outbound",
    "other",
    "fingerprint",
    "mid",
    "admission",
    "mc_wait",
];

struct Profile {
    current: usize,
    since: Instant,
    elapsed: [Duration; 10],
}

tokio::task_local! {
    static PROFILE: RefCell<Profile>;
}

pub(super) fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("THALAMUS_CC_STEP_PROFILE").is_some())
}

pub(crate) struct Phase(Option<usize>);

pub(crate) fn phase(current: usize) -> Phase {
    Phase(switch(current))
}

fn switch(current: usize) -> Option<usize> {
    PROFILE
        .try_with(|profile| {
            let mut profile = profile.borrow_mut();
            let previous = profile.current;
            let elapsed = profile.since.elapsed();
            profile.elapsed[previous] += elapsed;
            profile.current = current;
            profile.since = Instant::now();
            previous
        })
        .ok()
}

impl Drop for Phase {
    fn drop(&mut self) {
        if let Some(previous) = self.0 {
            let _ = switch(previous);
        }
    }
}

pub(super) async fn measure<T>(
    messages: usize,
    bytes: usize,
    future: impl Future<Output = T>,
) -> T {
    if !enabled() {
        return future.await;
    }
    PROFILE
        .scope(
            RefCell::new(Profile {
                current: OTHER,
                since: Instant::now(),
                elapsed: [Duration::ZERO; 10],
            }),
            async {
                let result = future.await;
                let _ = switch(OTHER);
                PROFILE.with(|profile| {
                    let profile = profile.borrow();
                    let mut row = serde_json::Map::new();
                    row.insert("messages".into(), messages.into());
                    row.insert("bytes".into(), bytes.into());
                    for (label, elapsed) in LABELS.iter().zip(profile.elapsed) {
                        row.insert((*label).into(), (elapsed.as_micros() as u64).into());
                    }
                    tracing::info!(target: "transform", "CC_STEP_PROFILE {}", serde_json::Value::Object(row));
                });
                result
            },
        )
        .await
}

pub(super) struct Publication(Option<Instant>, usize);

pub(super) fn publication(bytes: usize) -> Publication {
    Publication(enabled().then(Instant::now), bytes)
}

impl Drop for Publication {
    fn drop(&mut self) {
        if let Some(start) = self.0 {
            tracing::info!(target: "transform", "CC_STEP_PUBLICATION {{\"bytes\":{},\"elapsed_us\":{}}}", self.1, start.elapsed().as_micros());
        }
    }
}
