use super::{Endpoint, SURFACE};
use hyper::StatusCode;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone, Debug)]
pub(crate) struct StepExchange {
    pub session: String,
    pub started: Instant,
    pub finished: Instant,
    pub status: StatusCode,
    pub managed: bool,
    pub refusal: Option<String>,
}

#[derive(Clone, Default)]
pub(crate) struct StepExchanges(Arc<Mutex<Vec<StepExchange>>>);

impl StepExchanges {
    pub(crate) fn snapshot(&self) -> Vec<StepExchange> {
        self.0.lock().unwrap().clone()
    }
}

pub(super) struct InFlight<'a> {
    exchanges: &'a StepExchanges,
    session: String,
    started: Instant,
}

impl InFlight<'_> {
    pub(super) fn answered(self, (status, body): &(StatusCode, Value)) {
        let finished = Instant::now();
        self.exchanges.0.lock().unwrap().push(StepExchange {
            session: self.session,
            started: self.started,
            finished,
            status: *status,
            managed: body["managed"] == true,
            refusal: body["refused"].as_str().map(str::to_owned),
        });
    }
}

impl Endpoint {
    // Observe at the endpoint boundary so a reply from the wrong endpoint still counts,
    // even when it only tells the plugin the session isn't hosted here or to retry.
    pub(super) fn observe_step(&self, path: &str, value: &Value) -> Option<InFlight<'_>> {
        let exchanges = self.step_exchanges.get()?;
        (path == SURFACE && value["step"] == true).then(|| InFlight {
            exchanges,
            session: value["session_id"].as_str().unwrap_or_default().to_owned(),
            started: Instant::now(),
        })
    }
}

pub(crate) struct TwoStepEndpoints {
    pub heads: StepExchanges,
    pub workers: StepExchanges,
}

impl crate::opencode2::Running {
    pub(crate) fn watch_step_endpoints_for_test(&self) -> TwoStepEndpoints {
        TwoStepEndpoints {
            heads: self
                ._heads
                ._endpoint
                .step_exchanges
                .get_or_init(Default::default)
                .clone(),
            workers: self
                ._workers
                .as_ref()
                .expect("workers configured")
                ._endpoint
                .step_exchanges
                .get_or_init(Default::default)
                .clone(),
        }
    }
}
