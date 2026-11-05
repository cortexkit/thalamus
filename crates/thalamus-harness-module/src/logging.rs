//! Fleet diagnostics contain local reason labels and codes, never request or host output.
use crate::MODULE_ID;
use std::path::PathBuf;

/// Follow the daemon's data home, just as the gateway does. No path is resolved
/// until the CLI has accepted a run command. Each module identity this binary runs
/// as keeps its logs under its own data folder.
fn logs_dir(module_id: &str) -> Option<PathBuf> {
    std::env::var_os("XDG_DATA_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(|home| PathBuf::from(home).join(".local/share"))
        })
        .map(|home| home.join("cortexkit").join(module_id).join("logs"))
}

/// Logging failure must not take the harness offline. Stderr is the only
/// remaining diagnostic sink if the fleet writer cannot be installed.
pub fn install() -> Option<cortexkit_log::Handle> {
    install_for(MODULE_ID)
}

/// [`install`] for the module identity this process runs as.
pub fn install_for(module_id: &str) -> Option<cortexkit_log::Handle> {
    let result = logs_dir(module_id)
        .ok_or_else(|| "data_home_unavailable".to_owned())
        .and_then(|dir| {
            cortexkit_log::init(cortexkit_log::Config::in_dir(module_id, dir))
                .map_err(|_| "logger_init_failed".to_owned())
        });
    match result {
        Ok(handle) => Some(handle),
        Err(reason) => {
            // An I/O error may contain a path or a launch secret; report only a local label.
            eprintln!("{module_id} could not install the fleet logger: {reason}");
            None
        }
    }
}

/// Only locally constructed management/bridge responses may enter here. Extract
/// the error tag, not enum contents such as a moving session's holder.
pub(crate) fn refusal(target: &'static str, body: &serde_json::Value) {
    if body["decision"] == "deny" {
        tracing::warn!(target: "admission", component = target, reason = "request_refused", code = body["reason"].as_str().unwrap_or("not_admitted"), "harness admission denied");
        return;
    }
    let Some(error) = body.get("error") else {
        return;
    };
    // UI errors have a separate typed origin; their module code and message are
    // upstream data, not local admission labels.
    if error.get("source").is_some() {
        return;
    }
    let code = error
        .as_str()
        .or_else(|| {
            error
                .as_object()
                .and_then(|object| object.keys().next().map(String::as_str))
        })
        .unwrap_or("request_refused");
    tracing::warn!(target: "admission", component = target, reason = "request_refused", code, "harness request refused");
}

pub(crate) fn transition(component: &'static str, was_ready: bool, ready: bool) {
    if was_ready != ready {
        tracing::info!(target: "health", component, ready, reason = "health_transition", "harness component readiness changed");
    }
}

/// Log one model request's render as the host's plugin or extension timed it and reported
/// it after the request went out, in one fixed shape that people and monitors read:
/// `step render session=<id> elapsed_ms=<n> wait_ms=<n> entries=<n> view=<version or
/// none> cached=<true or false>`. `report` gives how long the render hook took from entry
/// to return (`elapsed_ms`), how much of that it waited for the module's answer to the
/// request, any wait on the compaction provider included (`wait_ms`), how many messages
/// the request carried (`entries`), the version of the view it rendered from
/// (`view_version`, null without one), and whether it reused the previous request's
/// rendering (`cached`). `session` is the host's own id for the session. A malformed
/// report is refused and logs nothing.
pub(crate) fn step_render(session: &str, report: &serde_json::Value) -> Result<(), &'static str> {
    let count = |key: &str| report[key].as_u64().ok_or("invalid_request");
    let (elapsed_ms, wait_ms, entries) =
        (count("elapsed_ms")?, count("wait_ms")?, count("entries")?);
    let view = match &report["view_version"] {
        serde_json::Value::Null => "none".to_owned(),
        version => version.as_u64().ok_or("invalid_request")?.to_string(),
    };
    let cached = report["cached"].as_bool().ok_or("invalid_request")?;
    tracing::info!(target: "step_render", session, elapsed_ms, wait_ms, entries, view = %view, cached, "step render");
    Ok(())
}

/// Milliseconds since `started`, for the timings the module logs.
pub(crate) fn elapsed_ms(started: std::time::Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    /// One logged event: its target, its message and every other field, as text.
    #[derive(Clone, Debug, PartialEq)]
    pub(crate) struct Logged {
        pub target: String,
        pub message: String,
        pub fields: BTreeMap<String, String>,
    }

    /// Every event logged on this thread with a message in `messages`, while it is in
    /// scope ([`crate::test_tracing::enter`]).
    #[derive(Clone, Default)]
    pub(crate) struct Lines {
        messages: &'static [&'static str],
        pub logged: Arc<Mutex<Vec<Logged>>>,
    }

    impl Lines {
        pub(crate) fn of(messages: &'static [&'static str]) -> (Self, crate::test_tracing::Guard) {
            let lines = Self {
                messages,
                logged: Arc::default(),
            };
            let guard = crate::test_tracing::enter(lines.clone());
            (lines, guard)
        }

        pub(crate) fn taken(&self) -> Vec<Logged> {
            std::mem::take(&mut *self.logged.lock().unwrap())
        }
    }

    impl crate::test_tracing::Capture for Lines {
        fn event(&self, event: &tracing::Event<'_>) {
            struct Visit<'a>(&'a mut BTreeMap<String, String>);
            impl tracing::field::Visit for Visit<'_> {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.insert(field.name().into(), value.into());
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name().into(), format!("{value:?}"));
                }
            }
            let mut fields = BTreeMap::new();
            event.record(&mut Visit(&mut fields));
            let message = fields.remove("message").unwrap_or_default();
            if self.messages.contains(&message.as_str()) {
                self.logged.lock().unwrap().push(Logged {
                    target: event.metadata().target().into(),
                    message,
                    fields,
                });
            }
        }
    }

    /// A field list as [`Logged::fields`] holds it.
    pub(crate) fn fields(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).into(), (*value).into()))
            .collect()
    }

    /// A render report is logged once, as one line with every field in its fixed order;
    /// a request with no view logs `view=none`, and a malformed report logs nothing.
    #[test]
    fn a_step_render_report_is_one_line_with_its_fields() {
        let (lines, _guard) = Lines::of(&["step render"]);
        let report = serde_json::json!({"elapsed_ms": 41, "wait_ms": 17, "entries": 12,
            "view_version": 3, "cached": false});
        super::step_render("ses_1", &report).unwrap();
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].target, "step_render");
        assert_eq!(
            logged[0].fields,
            fields(&[
                ("session", "ses_1"),
                ("elapsed_ms", "41"),
                ("wait_ms", "17"),
                ("entries", "12"),
                ("view", "3"),
                ("cached", "false")
            ])
        );
        let mut unviewed = report.clone();
        unviewed["view_version"] = serde_json::Value::Null;
        super::step_render("ses_1", &unviewed).unwrap();
        assert_eq!(lines.taken()[0].fields["view"], "none");
        let mut broken = report;
        broken["wait_ms"] = serde_json::json!("soon");
        assert_eq!(super::step_render("ses_1", &broken), Err("invalid_request"));
        assert_eq!(lines.taken(), [], "a malformed report logs nothing");
    }
}
