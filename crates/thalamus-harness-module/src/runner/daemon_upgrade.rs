//! The announced reconnect gap and the calls whose direct replies it cut off.
use cortexkit_role_llm_runner::run::HeldCall;
use std::collections::BTreeMap;
use std::sync::Mutex;
use tokio::sync::watch;

pub(crate) const CAUSE: &str = "daemon_upgrade";

pub(crate) fn unknown() -> serde_json::Value {
    serde_json::json!(crate::native_tools::Outcome::unknown(
        "result_lost",
        serde_json::json!({"cause": CAUSE})
    ))
}

type Dispatch = (String, String, u64);
type HeldByDispatch = BTreeMap<Dispatch, (Option<String>, HeldCall)>;

#[derive(Clone, Copy, Default)]
struct State {
    generation: u64,
    reconnecting: bool,
}

#[derive(Default)]
pub(crate) struct Upgrade {
    state: watch::Sender<State>,
    held: Mutex<HeldByDispatch>,
}

impl Upgrade {
    // The control connection will call these when it supports the upgrade protocol.
    #[allow(dead_code)]
    pub(crate) fn raise(&self) {
        self.state.send_if_modified(|state| {
            if state.reconnecting {
                return false;
            }
            state.generation += 1;
            state.reconnecting = true;
            true
        });
    }

    #[allow(dead_code)]
    pub(crate) fn clear(&self) {
        self.state.send_modify(|state| state.reconnecting = false);
    }

    pub(crate) fn generation(&self) -> u64 {
        self.state.borrow().generation
    }

    pub(crate) fn cut_off(&self, sent: u64) -> bool {
        let state = self.state.borrow();
        // The old route's error can reach its request task after the reconnect finishes.
        state.reconnecting || state.generation != sent
    }

    pub(crate) async fn wait_clear(&self, deadline: tokio::time::Instant) -> bool {
        let mut state = self.state.subscribe();
        let cleared =
            tokio::time::timeout_at(deadline, state.wait_for(|state| !state.reconnecting))
                .await
                .is_ok_and(|answer| answer.is_ok());
        cleared
    }

    pub(crate) fn hold(
        &self,
        session: &str,
        run: Option<String>,
        call: HeldCall,
        dispatches: u64,
    ) -> Held<'_> {
        let key = (session.to_owned(), call.call_key.clone(), dispatches);
        self.held.lock().unwrap().insert(key.clone(), (run, call));
        Held { upgrade: self, key }
    }

    pub(super) fn held_calls(&self, session: &str, run: &str) -> Vec<HeldCall> {
        let mut calls: Vec<_> = self
            .held
            .lock()
            .unwrap()
            .iter()
            .rev()
            .filter(|((reference, _, _), (active, _))| {
                reference == session && active.as_deref().is_none_or(|active| active == run)
            })
            .map(|(_, (_, held))| held.clone())
            .collect();
        calls.dedup_by(|a, b| a.call_key == b.call_key);
        calls.reverse();
        calls
    }
}

pub(crate) struct Held<'a> {
    upgrade: &'a Upgrade,
    key: Dispatch,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.upgrade.held.lock().unwrap().remove(&self.key);
    }
}
