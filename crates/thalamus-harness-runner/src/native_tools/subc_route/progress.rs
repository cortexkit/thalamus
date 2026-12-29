//! Silence belongs to one request, never to the connection carrying it.

use std::time::Duration;
use subc_client_rs::consumer::CallProgress;
use tokio::time::{sleep_until, Instant};

const SILENCE: Duration = Duration::from_millis(cortexkit_role_tool_provider::KEEPALIVE_SILENCE_MS);

/// Drain bodies without inspecting or recording them. The client stamps even
/// a frame that did not fit in the buffer, so consult its clock at expiry.
/// The caller polls the terminal reply first and keeps it alive for CANCEL.
pub(super) async fn silence(mut progress: CallProgress) {
    let start = Instant::now();
    let mut until = start + SILENCE;
    let mut open = true;
    loop {
        tokio::select! {
            biased;
            _ = sleep_until(until) => {
                until = progress.last_frame_at().unwrap_or(start) + SILENCE;
                if until <= Instant::now() {
                    return;
                }
            }
            frame = progress.next(), if open => open = frame.is_some(),
        }
    }
}
