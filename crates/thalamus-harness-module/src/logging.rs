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
/// (`view_version`, null without one), and whether it took the messages kept below a
/// compaction marker from what it had already rebuilt for that marker, instead of asking
/// the module for them (`cached`; always false for a request with no marker).
/// `session` is the host's own id for the session. A malformed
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

/// The parts a render's report times, in the order a render does them: the request to
/// the module until its response's headers, reading the response's body, parsing it;
/// then the plugin's own work: checking the plan's tools and setting the system text,
/// noting the request's media, reading the session's rows from the host, numbering the
/// request by counting on and comparing with the plan ([`step_numbers`]), rebuilding the
/// rows kept below a compaction marker, rendering the messages from the plan, placing
/// rides (messages sent to the agent that the module delivered with a tool's result, so
/// they follow that result), placing plan notes, building the tool list, digesting the
/// request for a fork, and joining the request from the last one to compare
/// ([`step_joined`]). A request built from a short answer does none of the parts after
/// `parse`: all of its building is the one part `short`. `holder_body` and
/// `holder_forward` lie inside `headers`: what the holder in front of the module says
/// the request spent there, receiving its body and waiting for the module's answer
/// (`holder::plugin`).
const RENDER_PARTS: [&str; 12] = [
    "headers", "body", "parse", "head", "media", "rows", "numbers", "below", "plan", "rides",
    "notes", "tools",
];

/// Log where a render's time went, when its report says (`parts_us`, microseconds by
/// part, which a plugin built before the member existed doesn't send): one line,
/// `step render parts session=<id> answer_chars=<n> headers_us=<n> ... digest_us=<n>`,
/// with `-` for a part the render didn't do. `answer_chars` is the length of the
/// module's answer as the plugin read it.
pub(crate) fn step_render_parts(session: &str, report: &serde_json::Value) {
    let Some(parts) = report["parts_us"].as_object() else {
        return;
    };
    let part = |name: &str| Ms(parts.get(name).and_then(serde_json::Value::as_u64));
    let [headers, body, parse, head, media, rows, numbers, below, plan, rides, notes, tools] =
        RENDER_PARTS.map(&part);
    tracing::info!(target: "step_render", session, answer_chars = %part("answer_chars"),
        headers_us = %headers, body_us = %body, parse_us = %parse, head_us = %head,
        media_us = %media, rows_us = %rows, numbers_us = %numbers, below_us = %below,
        plan_us = %plan,
        rides_us = %rides, notes_us = %notes, tools_us = %tools, digest_us = %part("digest"),
        joined_us = %part("joined"), short_us = %part("short"),
        holder_body_us = %part("holder_body"), holder_forward_us = %part("holder_forward"),
        "step render parts");
}

/// Log what a render's report says about its numbers (`numbers`, which a plugin built
/// before the member existed doesn't send). The plugin numbers each request's messages a
/// second way, by counting on from the request alone, and compares with the numbers of
/// the plan the request was rendered from; requests are not rendered from that count yet.
/// A report where the two agree logs `step numbers session=<id> compared=<n>` at debug
/// level. One where they differ logs a warning naming the stored message, the position
/// and kind of the part in its request message, and each side's number (`none` for a part
/// one side gives no number): the count can't replace the plan's numbers while any
/// session logs this.
pub(crate) fn step_numbers(session: &str, report: &serde_json::Value) {
    let numbers = &report["numbers"];
    let Some(compared) = numbers["compared"].as_u64() else {
        return;
    };
    let differ = &numbers["differ"];
    if differ.is_null() {
        tracing::debug!(target: "step_render", session, compared, "step numbers");
        return;
    }
    let number = |value: &serde_json::Value| {
        value
            .as_u64()
            .map_or_else(|| "none".to_owned(), |n| n.to_string())
    };
    tracing::warn!(target: "step_render", session, compared,
        mid = differ["mid"].as_str().unwrap_or_default(),
        part = differ["part"].as_u64().unwrap_or_default(),
        kind = differ["kind"].as_str().unwrap_or_default(),
        module = %number(&differ["module"]), counted = %number(&differ["counted"]),
        "step numbers differ");
}

/// Log what a render's report says about joining (`joined`, which a plugin built before
/// the member existed doesn't send). Besides rendering each request in full, the plugin
/// builds it a second way: the messages it sent for the session's last request, as they
/// were, with the newly appended ones rendered after them. It compares the two and sends
/// only the full render. One line per report, `step joined session=<id> outcome=<o>`:
/// - `outcome=same tail=<n> short=false`: the joined request is the same bytes; it
///   appended `n` messages;
/// - `outcome=same tail=<n> short=true`: the joined request is the one that went out,
///   from a short answer (`opencode2::short_answer`), with no full render beside it;
/// - `outcome=not reason=<why>`: it couldn't be joined (nothing kept yet, or the view,
///   the plan or the compaction marker changed, or earlier messages did);
/// - `outcome=differs tail=<n> at=<message> in=sent|appended`, a warning: the bytes
///   differ, first at that message, in the part already sent or in the appended part;
/// - `outcome=earlier_changed`, a warning: a message of the last request changed although
///   its first and last message stayed, which joining doesn't look for;
/// - `outcome=head_changed`, a warning: the system text or the tools kept from the last
///   request aren't this request's, under the same plan generation;
/// - `outcome=failed error=<name>`, a warning: the attempt itself threw.
///
/// Requests can't be built by joining while any session logs one of the warnings.
pub(crate) fn step_joined(session: &str, report: &serde_json::Value) {
    let joined = &report["joined"];
    if !joined.is_object() {
        return;
    }
    let tail = Ms(joined["tail"].as_u64());
    if let Some(reason) = joined["not"].as_str() {
        if reason == "failed" {
            let error = joined["error"].as_str().unwrap_or("unknown");
            tracing::warn!(target: "step_render", session, outcome = "failed", error, "step joined");
        } else {
            tracing::info!(target: "step_render", session, outcome = "not", reason, "step joined");
        }
    } else if joined["differ"].is_object() {
        let differ = &joined["differ"];
        tracing::warn!(target: "step_render", session, outcome = "differs", tail = %tail,
            at = differ["at"].as_u64().unwrap_or_default(),
            r#in = differ["in"].as_str().unwrap_or_default(), "step joined");
    } else if joined["earlier_changed"] == true {
        tracing::warn!(target: "step_render", session, outcome = "earlier_changed", tail = %tail, "step joined");
    } else if joined["head_changed"] == true {
        tracing::warn!(target: "step_render", session, outcome = "head_changed", tail = %tail, "step joined");
    } else {
        let short = joined["short"] == true;
        tracing::info!(target: "step_render", session, outcome = "same", tail = %tail, short, "step joined");
    }
}

/// Log what a render's report says about asking (`asked`, which a plugin built before
/// the member existed doesn't send). The plugin asks the module before every model
/// request. It also works out, from what the module told it ahead, whether the request
/// had anything to ask for (`runner::step_asks`), and when it had not, what the answer
/// held that it would have missed. One line per report, `step asked session=<id>`:
/// - `must=<why> bytes=<n>`: the request had to ask (a run's first request, a run with a
///   limit, something waiting, a request grown past its room, nothing to join from);
/// - `must=- bytes=<n>`: it had nothing to ask for, and the answer held nothing new;
/// - `must=- bytes=<n> missed=<what>`, a warning: it had nothing to ask for by what it
///   was told, and the answer held something: `held:<why>` (the answer wasn't "what you
///   hold, plus the new messages": `view_changed` is a view handed over after the last
///   tool call was answered), `ride` (a send landed), `rode:<causes>` (the step asked the
///   compaction provider for a view), `setup` (the step sent the provider a Setup),
///   `install` (a plan change) or `changed:<members>` (members of the answer the plugin
///   would have reused from the last asked step are no longer the same).
///
/// A request can go out without asking only while `missed` names nothing but a view or
/// a send that arrived after the last tool call's answer, which then waits one request.
///
/// With the host's `unasked_steps` on, a request with nothing to ask for does go out
/// without asking; its line says `must=- bytes=<n> unasked=true`.
pub(crate) fn step_asked(session: &str, report: &serde_json::Value) {
    let asked = &report["asked"];
    if !asked.is_object() {
        return;
    }
    let must = asked["must"].as_str().unwrap_or("-");
    let bytes = Ms(asked["bytes"].as_u64());
    if asked["unasked_at_ms"].is_u64() {
        tracing::info!(target: "step_render", session, must, bytes = %bytes, unasked = true, "step asked");
        return;
    }
    match asked["missed"].as_str() {
        Some(missed) => {
            tracing::warn!(target: "step_render", session, must, bytes = %bytes, missed, "step asked");
        }
        None => tracing::info!(target: "step_render", session, must, bytes = %bytes, "step asked"),
    }
}

/// Log how the module spent one model request's exchange with the plugin, from the
/// request's arrival to its answer's return, in microseconds: `admit_us` before the
/// route's handler is called (the checks every plugin request passes), `handler_us` in
/// the handler (what the `step answer` line breaks down), `keep_us` around the handler
/// (finding an answer kept for the request id, and keeping this one), and `after_us`
/// from there to the return.
pub(crate) fn step_exchange(session: &str, [admit, handler, keep, after]: [u64; 4]) {
    tracing::info!(target: "step_render", session, elapsed_us = admit + handler + keep + after,
        admit_us = admit, handler_us = handler, keep_us = keep, after_us = after,
        "step exchange");
}

/// Milliseconds since `started`, for the timings the module logs.
pub(crate) fn elapsed_ms(started: std::time::Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// The phases of the module's answer to one model request (bringing in the host's new
/// messages, the request's surface, the tool-result sends that land on it, the
/// compaction step, the step limits), logged once when the answer returns, whichever
/// way it returns, in one fixed shape beside `step render`: `step answer session=<id>
/// elapsed_ms=<n> bring_in_ms=<n> surface_ms=<n> rides_ms=<n> compaction_ms=<n>
/// limits_ms=<n> setup_ms=<n> ride_ms=<n>`. Each phase's time is what passed since the
/// phase before it, and a phase the answer didn't reach reads `-`. The last two say how
/// much of the compaction step waited on its provider ([`ProviderWaits`]): `setup_ms`
/// the round trips of the Setup calls the step made, `ride_ms` the waits for a ride's
/// view, each summed over the step's calls and `-` when it made none. New fields go only
/// at the end, because other tools parse this line. Nothing is logged for an answer that
/// isn't a model request's.
pub(crate) struct StepPhases {
    session: String,
    step: bool,
    started: std::time::Instant,
    last: std::time::Instant,
    phases: [Option<u64>; PHASES.len()],
    waits: ProviderWaits,
}

/// How long a model request's compaction step waited on its session's compaction
/// provider, by the kind of call, each summed over the calls of that kind and `None`
/// when the step made none. A call that failed or ran out of time counts the time it
/// took.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ProviderWaits {
    /// The round trips of its Setup calls.
    pub setup_ms: Option<u64>,
    /// Its waits for a ride's view.
    pub ride_ms: Option<u64>,
}

impl ProviderWaits {
    /// These and `other`, each kind summed.
    pub(crate) fn add(self, other: Self) -> Self {
        let sum = |a: Option<u64>, b: Option<u64>| match (a, b) {
            (Some(a), Some(b)) => Some(a.saturating_add(b)),
            (a, b) => a.or(b),
        };
        Self {
            setup_ms: sum(self.setup_ms, other.setup_ms),
            ride_ms: sum(self.ride_ms, other.ride_ms),
        }
    }
}

/// The phases [`StepPhases`] times, in the order an answer reaches them.
const PHASES: [&str; 5] = ["bring_in", "surface", "rides", "compaction", "limits"];

/// A phase's milliseconds, or `-` for a phase the answer didn't reach.
struct Ms(Option<u64>);

impl std::fmt::Display for Ms {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(ms) => write!(f, "{ms}"),
            None => f.write_str("-"),
        }
    }
}

impl StepPhases {
    pub(crate) fn new(session: &str, step: bool) -> Self {
        let now = std::time::Instant::now();
        Self {
            session: session.to_owned(),
            step,
            started: now,
            last: now,
            phases: [None; PHASES.len()],
            waits: ProviderWaits::default(),
        }
    }

    /// Add `waits`, what a compaction step of this answer waited on its provider, to
    /// those the line reports.
    pub(crate) fn provider(&mut self, waits: ProviderWaits) {
        self.waits = self.waits.add(waits);
    }

    /// End the phase called `name`, one of [`PHASES`], now.
    pub(crate) fn mark(&mut self, name: &str) {
        if let Some(index) = PHASES.iter().position(|phase| *phase == name) {
            self.phases[index] = Some(elapsed_ms(self.last));
        }
        self.last = std::time::Instant::now();
    }
}

impl Drop for StepPhases {
    fn drop(&mut self) {
        if !self.step {
            return;
        }
        let [bring_in, surface, rides, compaction, limits] = self.phases;
        let ProviderWaits { setup_ms, ride_ms } = self.waits;
        tracing::info!(target: "step_render", session = %self.session,
            elapsed_ms = elapsed_ms(self.started), bring_in_ms = %Ms(bring_in),
            surface_ms = %Ms(surface), rides_ms = %Ms(rides),
            compaction_ms = %Ms(compaction), limits_ms = %Ms(limits),
            setup_ms = %Ms(setup_ms), ride_ms = %Ms(ride_ms), "step answer");
    }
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

    /// A report whose counted numbers differ from the plan's logs one warning naming the
    /// part and each side's number; one where they agree logs only at debug level, and a
    /// report without the member logs nothing.
    #[test]
    fn a_report_whose_counted_numbers_differ_logs_where() {
        let (lines, _guard) = Lines::of(&["step numbers", "step numbers differ"]);
        let report = serde_json::json!({"numbers": {"compared": 9, "differ":
            {"mid": "msg_a", "part": 0, "kind": "text", "module": null, "counted": 8}}});
        super::step_numbers("ses_1", &report);
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].message, "step numbers differ");
        assert_eq!(
            logged[0].fields,
            fields(&[
                ("session", "ses_1"),
                ("compared", "9"),
                ("mid", "msg_a"),
                ("part", "0"),
                ("kind", "text"),
                ("module", "none"),
                ("counted", "8")
            ])
        );
        super::step_numbers("ses_1", &serde_json::json!({"numbers": {"compared": 9}}));
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].message, "step numbers");
        assert_eq!(
            logged[0].fields,
            fields(&[("session", "ses_1"), ("compared", "9")])
        );
        super::step_numbers("ses_1", &serde_json::json!({"elapsed_ms": 4}));
        assert_eq!(lines.taken(), [], "a report without numbers logs nothing");
    }

    /// A report of whether a request had anything to ask logs one line, with why it had
    /// to ask or `-`, and what a request with nothing to ask would have missed.
    #[test]
    fn an_asked_report_logs_why_or_what_was_missed() {
        let (lines, _guard) = Lines::of(&["step asked"]);
        let log = |asked: serde_json::Value| {
            super::step_asked("ses_1", &serde_json::json!({"asked": asked}));
            let mut logged = lines.taken();
            assert_eq!(logged.len(), 1, "{logged:?}");
            logged.remove(0).fields
        };
        assert_eq!(
            log(serde_json::json!({"must": "run_start", "bytes": 412})),
            fields(&[
                ("session", "ses_1"),
                ("must", "run_start"),
                ("bytes", "412")
            ])
        );
        assert_eq!(
            log(serde_json::json!({"bytes": 9001})),
            fields(&[("session", "ses_1"), ("must", "-"), ("bytes", "9001")])
        );
        assert_eq!(
            log(serde_json::json!({"bytes": 77, "missed": "held:view_changed"})),
            fields(&[
                ("session", "ses_1"),
                ("must", "-"),
                ("bytes", "77"),
                ("missed", "held:view_changed")
            ])
        );
        super::step_asked("ses_1", &serde_json::json!({}));
        assert_eq!(lines.taken(), [], "a report that says nothing logs nothing");
    }

    /// A report of a joined request logs one line: the same bytes and a reason not to
    /// join as information, different bytes as a warning that says where.
    #[test]
    fn a_joined_report_logs_its_outcome() {
        let (lines, _guard) = Lines::of(&["step joined"]);
        let log = |joined: serde_json::Value| {
            super::step_joined("ses_1", &serde_json::json!({"joined": joined}));
            let mut logged = lines.taken();
            assert_eq!(logged.len(), 1, "{logged:?}");
            logged.remove(0).fields
        };
        assert_eq!(
            log(serde_json::json!({"tail": 3})),
            fields(&[
                ("session", "ses_1"),
                ("outcome", "same"),
                ("tail", "3"),
                ("short", "false")
            ])
        );
        assert_eq!(
            log(serde_json::json!({"tail": 1, "short": true})),
            fields(&[
                ("session", "ses_1"),
                ("outcome", "same"),
                ("tail", "1"),
                ("short", "true")
            ])
        );
        assert_eq!(
            log(serde_json::json!({"not": "view_changed"})),
            fields(&[
                ("session", "ses_1"),
                ("outcome", "not"),
                ("reason", "view_changed")
            ])
        );
        assert_eq!(
            log(serde_json::json!({"tail": 2, "differ": {"at": 41, "in": "appended"}})),
            fields(&[
                ("session", "ses_1"),
                ("outcome", "differs"),
                ("tail", "2"),
                ("at", "41"),
                ("in", "appended")
            ])
        );
        assert_eq!(
            log(serde_json::json!({"tail": 0, "earlier_changed": true})),
            fields(&[
                ("session", "ses_1"),
                ("outcome", "earlier_changed"),
                ("tail", "0")
            ])
        );
        assert_eq!(
            log(serde_json::json!({"tail": 2, "head_changed": true})),
            fields(&[
                ("session", "ses_1"),
                ("outcome", "head_changed"),
                ("tail", "2")
            ])
        );
        assert_eq!(
            log(serde_json::json!({"not": "failed", "error": "TypeError"})),
            fields(&[
                ("session", "ses_1"),
                ("outcome", "failed"),
                ("error", "TypeError")
            ])
        );
        super::step_joined("ses_1", &serde_json::json!({"elapsed_ms": 4}));
        assert_eq!(
            lines.taken(),
            [],
            "a report without the member logs nothing"
        );
    }

    /// A model request's answer logs its phases once when it returns, the phases it
    /// didn't reach as `-`, and an answer that isn't a model request's logs nothing.
    #[test]
    fn a_step_answer_logs_its_phases_once_when_it_returns() {
        let (lines, _guard) = Lines::of(&["step answer"]);
        {
            let mut phases = super::StepPhases::new("ses_1", true);
            phases.mark("bring_in");
            phases.mark("surface");
            // The answer returns here, as a refused step does, before its later phases.
        }
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].target, "step_render");
        let fields = &logged[0].fields;
        assert_eq!(fields["session"], "ses_1");
        for reached in ["elapsed_ms", "bring_in_ms", "surface_ms"] {
            assert!(
                fields[reached].parse::<u64>().is_ok(),
                "{reached}: {fields:?}"
            );
        }
        for missed in [
            "rides_ms",
            "compaction_ms",
            "limits_ms",
            "setup_ms",
            "ride_ms",
        ] {
            assert_eq!(fields[missed], "-", "{missed}: {fields:?}");
        }
        drop(super::StepPhases::new("ses_1", false));
        assert_eq!(
            lines.taken(),
            [],
            "an answer that isn't a model request's logs nothing"
        );
    }

    /// A step answer reports what its compaction steps waited on the provider, each kind
    /// summed over the steps that made such a call, and `-` for a kind none made.
    #[test]
    fn a_step_answer_reports_its_provider_waits_summed_by_kind() {
        let (lines, _guard) = Lines::of(&["step answer"]);
        {
            let mut phases = super::StepPhases::new("ses_1", true);
            phases.provider(super::ProviderWaits {
                setup_ms: Some(7),
                ride_ms: None,
            });
            phases.provider(super::ProviderWaits::default());
            phases.provider(super::ProviderWaits {
                setup_ms: Some(5),
                ride_ms: None,
            });
        }
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].fields["setup_ms"], "12", "{logged:?}");
        assert_eq!(logged[0].fields["ride_ms"], "-", "{logged:?}");
    }
}
