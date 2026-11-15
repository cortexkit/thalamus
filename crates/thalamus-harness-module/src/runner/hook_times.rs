//! How long the hosts' per-request hooks take on live sessions, for the module's health.
//!
//! Before each model request the host calls our hook: the OpenCode 2 plugin's or the Pi
//! extension's. The hook either asks the module what the request must carry, or builds
//! the request from what it already holds and asks nothing. After the request went out it
//! reports how long it took (`logging::step_render`). Each report is noted here, and the
//! module's health shows, per host, the median, 95th and 99th percentile of the newest
//! [`KEPT`] requests, how many of them asked the module, and the same percentiles for the
//! requests that asked and for those that did not.
//!
//! The times are the hook's own, in whole milliseconds by the host process's clock. They
//! are kept in memory only: a report arrives after its request went out, noting it writes
//! nothing to the store, and a module restart starts the count again.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

use serde_json::{json, Value};

/// How many of a host's newest requests the percentiles are taken over. At a few bytes
/// each this stays small, and it covers about an hour of a busy day's requests.
const KEPT: usize = 2048;

/// One reported request: the hook's time, and whether the hook asked the module.
#[derive(Clone, Copy)]
struct Request {
    elapsed_ms: u32,
    asked: bool,
}

/// Each host's newest reported requests, by harness name.
#[derive(Default)]
pub(crate) struct HookTimes {
    hosts: Mutex<BTreeMap<&'static str, VecDeque<Request>>>,
}

impl HookTimes {
    /// Note one request of `harness`: its hook took `elapsed_ms` and `asked` the module
    /// or not. The oldest noted request is forgotten once [`KEPT`] are held.
    pub(crate) fn note(&self, harness: &'static str, elapsed_ms: u64, asked: bool) {
        let mut hosts = self.hosts.lock().unwrap_or_else(|p| p.into_inner());
        let requests = hosts.entry(harness).or_default();
        if requests.len() == KEPT {
            requests.pop_front();
        }
        requests.push_back(Request {
            elapsed_ms: u32::try_from(elapsed_ms).unwrap_or(u32::MAX),
            asked,
        });
    }

    /// What health shows: for each host that reported a request since the module started,
    /// `requests` (how many are held, at most [`KEPT`]), `asked` (how many of them asked
    /// the module), and the percentiles of all of them (`hook_ms`), of those that asked
    /// (`asked_hook_ms`) and of those that did not (`unasked_hook_ms`). A group with no
    /// request is left out. A host that reported nothing is absent.
    pub(crate) fn snapshot(&self) -> Value {
        let hosts = self.hosts.lock().unwrap_or_else(|p| p.into_inner());
        let mut shown = serde_json::Map::new();
        for (harness, requests) in hosts.iter() {
            let times = |keep: &dyn Fn(&Request) -> bool| -> Vec<u32> {
                requests
                    .iter()
                    .filter(|request| keep(request))
                    .map(|request| request.elapsed_ms)
                    .collect()
            };
            let asked = times(&|request| request.asked);
            let mut host = json!({"requests": requests.len(), "asked": asked.len()});
            for (name, group) in [
                ("hook_ms", times(&|_| true)),
                ("asked_hook_ms", asked),
                ("unasked_hook_ms", times(&|request| !request.asked)),
            ] {
                if let Some(percentiles) = percentiles(group) {
                    host[name] = percentiles;
                }
            }
            shown.insert((*harness).to_owned(), host);
        }
        Value::Object(shown)
    }
}

/// The median, 95th and 99th percentile of `times`, each the smallest time that at least
/// that share of the requests did not exceed; `None` for no request.
fn percentiles(mut times: Vec<u32>) -> Option<Value> {
    if times.is_empty() {
        return None;
    }
    times.sort_unstable();
    let at = |percent: usize| times[(times.len() * percent).div_ceil(100).max(1) - 1];
    Some(json!({"p50": at(50), "p95": at(95), "p99": at(99)}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_host_shows_its_requests_split_by_whether_they_asked() {
        let times = HookTimes::default();
        // A hundred requests that asked nothing, taking 1 ms, except one of 9 ms; and four
        // that asked the module.
        for n in 0..100 {
            times.note("opencode2", if n == 7 { 9 } else { 1 }, false);
        }
        for elapsed in [40, 60, 80, 300] {
            times.note("opencode2", elapsed, true);
        }
        let shown = times.snapshot();
        assert_eq!(
            shown,
            json!({"opencode2": {
                "requests": 104, "asked": 4,
                "hook_ms": {"p50": 1, "p95": 1, "p99": 80},
                "asked_hook_ms": {"p50": 60, "p95": 300, "p99": 300},
                "unasked_hook_ms": {"p50": 1, "p95": 1, "p99": 1},
            }})
        );
    }

    #[test]
    fn a_host_with_no_report_is_absent_and_an_empty_group_is_left_out() {
        let times = HookTimes::default();
        assert_eq!(times.snapshot(), json!({}));
        times.note("pi", 12, true);
        assert_eq!(
            times.snapshot(),
            json!({"pi": {
                "requests": 1, "asked": 1,
                "hook_ms": {"p50": 12, "p95": 12, "p99": 12},
                "asked_hook_ms": {"p50": 12, "p95": 12, "p99": 12},
            }})
        );
    }

    #[test]
    fn only_the_newest_requests_are_held() {
        let times = HookTimes::default();
        // Old slow requests are pushed out by newer fast ones.
        for _ in 0..KEPT {
            times.note("opencode2", 500, true);
        }
        for _ in 0..KEPT {
            times.note("opencode2", 2, false);
        }
        assert_eq!(
            times.snapshot(),
            json!({"opencode2": {
                "requests": KEPT, "asked": 0,
                "hook_ms": {"p50": 2, "p95": 2, "p99": 2},
                "unasked_hook_ms": {"p50": 2, "p95": 2, "p99": 2},
            }})
        );
    }
}
