use cortexkit_bus_client::ConnectionState;
use std::{sync::Mutex, time::Duration};
use tokio::{sync::watch, time::Instant};

pub(super) const UNREACHABLE_AFTER_MS: u64 = 60_000;

#[derive(Default)]
pub(crate) struct Reachability(Mutex<State>);

#[derive(Default)]
struct State {
    client: Option<watch::Receiver<ConnectionState>>,
    sdk_outage: Option<u64>,
    unreachable_since: Option<Instant>,
}

impl State {
    fn refresh(&mut self) {
        let Some(client) = &self.client else { return };
        match *client.borrow() {
            ConnectionState::Connected => {
                self.sdk_outage = None;
                self.unreachable_since = None;
            }
            ConnectionState::Reconnecting { since_unix_ms }
                if self.sdk_outage != Some(since_unix_ms) =>
            {
                // The SDK timestamps the actual disconnect, which may predate
                // the first health read. Once sampled, age it monotonically.
                let elapsed = Duration::from_millis(crate::now().0.saturating_sub(since_unix_ms));
                let now = Instant::now();
                self.unreachable_since = Some(now.checked_sub(elapsed).unwrap_or(now));
                self.sdk_outage = Some(since_unix_ms);
            }
            _ => {}
        }
    }
}

impl Reachability {
    pub(crate) fn start(&self, started: Instant) {
        self.0.lock().unwrap().unreachable_since = Some(started);
    }

    pub(crate) fn connected(&self, client: watch::Receiver<ConnectionState>) {
        let mut state = self.0.lock().unwrap();
        // BusClient::connect only returns after a successful dial.
        state.unreachable_since = None;
        state.sdk_outage = None;
        state.client = Some(client);
        state.refresh();
    }

    pub(crate) fn detach_client(&self) {
        let mut state = self.0.lock().unwrap();
        state.refresh();
        // Dropping a client isn't evidence of an outage. Keep any outage it
        // already reported, but don't start the clock on an intentional close.
        state.client = None;
    }

    pub(crate) fn dial_started(&self) {
        // Callers can time out a dial, so start tracking before awaiting it.
        self.0
            .lock()
            .unwrap()
            .unreachable_since
            .get_or_insert_with(Instant::now);
    }

    pub(super) fn age_ms(&self) -> Option<u64> {
        let mut state = self.0.lock().unwrap();
        state.refresh();
        state
            .unreachable_since
            .map(|since| since.elapsed().as_millis() as u64)
    }
}
