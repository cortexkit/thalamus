//! The scripted call-yield provider: a held call of the tools provider that can hand back
//! (tool-provider `call-yield/v1`), and the adapter's own log of what reached that
//! provider and of when the module's store first held each send. Every observation comes
//! from a request the provider received or a row the store holds, never from a runner
//! reply or from the fixture's configuration.
use super::*;
use std::path::{Path, PathBuf};

/// One held call that can be handed back, by the arguments it is made with.
pub struct Fixture {
    session: String,
    /// The instance whose store the session's sends are read from.
    root: PathBuf,
    /// Whether the yield answer and the call's handed-back reply wait for the case's
    /// release.
    blocked: bool,
    released: bool,
    /// The key the call reached the provider under.
    pub call_key: Option<String>,
    /// Every `tool.yield` and `tool.withdraw` request for the call, as it arrived.
    pub yields: Vec<Value>,
    pub withdrawals: Vec<Value>,
    /// The provider is one from before `arguments.reason` and refuses a withdrawal with it.
    refuses_reason: bool,
    /// The log position of the first yield answer the provider sent.
    pub answered_at: Option<u64>,
    /// The interim text the call is handed back with ([`interim`]).
    pub interim: String,
}

/// The interim text of a handed-back call whose case names none of its own.
const INTERIM: &str = "Handed back: the scripted work goes on, and its result follows as a notice.";

/// The adapter's one observation log: positions handed out in the order events were seen.
#[derive(Default)]
pub struct Log {
    next: u64,
    /// The position at which the module's store was first seen holding each send, by
    /// session and send id.
    pub stored: BTreeMap<(String, String), u64>,
}

impl Log {
    fn next(&mut self) -> u64 {
        self.next += 1;
        self.next
    }
}

/// The yielded held reply a handed-back call ends on: interim content, marked as work
/// that goes on at the provider. The provider answers it verbatim ([`MCP_RESULT`]).
pub fn interim(state: &State, key: &str) -> Value {
    let text = state
        .call_yields
        .get(key)
        .map_or(INTERIM, |fixture| &fixture.interim);
    json!({(MCP_RESULT): {
        "content": [{"type": "text", "text": text}],
        "held": {"reason": "running", "yielded": true},
    }})
}

/// The member of a scripted result the provider answers verbatim as an MCP tool result
/// (`src/provider.rs`).
const MCP_RESULT: &str = "conformance_mcp_result";

pub fn install(shared: &Shared, session: &str, root: PathBuf, arguments: &Value, blocked: bool) {
    shared.0.lock().unwrap().call_yields.insert(
        arguments.to_string(),
        Fixture {
            session: session.into(),
            root,
            blocked,
            released: false,
            call_key: None,
            yields: Vec::new(),
            withdrawals: Vec::new(),
            refuses_reason: false,
            answered_at: None,
            interim: INTERIM.to_owned(),
        },
    );
}

/// Let a fixture's withheld yield answer and handed-back reply go; a call that was never
/// asked to hand back then ends on its scripted result.
pub fn release(shared: &Shared, arguments: &Value) {
    if let Some(fixture) = shared
        .0
        .lock()
        .unwrap()
        .call_yields
        .get_mut(&arguments.to_string())
    {
        fixture.released = true;
    }
    shared.1.notify_all();
}

/// Note the key a fixture's call reached the provider under (a `/tool` request `body`).
pub fn received(state: &mut State, key: &str, body: &Value) {
    if let Some(fixture) = state.call_yields.get_mut(key) {
        if let Some(call_key) = body["native_call"]["call_key"].as_str() {
            fixture.call_key = Some(call_key.to_owned());
        }
    }
}

/// How a fixture's waiting call ends, once it may: `Some(true)` on the handed-back reply
/// (a yield was answered), `Some(false)` on its scripted result (released without a
/// yield), `None` while it keeps waiting.
pub fn ending(state: &State, key: &str) -> Option<bool> {
    let fixture = state.call_yields.get(key)?;
    if fixture.answered_at.is_some() {
        Some(true)
    } else if fixture.released && fixture.yields.is_empty() {
        Some(false)
    } else {
        None
    }
}

fn by_call_key<'a>(state: &'a mut State, request: &Value) -> Option<&'a mut Fixture> {
    let key = request["arguments"]["call_key"].as_str()?;
    state
        .call_yields
        .values_mut()
        .find(|fixture| fixture.call_key.as_deref() == Some(key))
}

/// The send id a sender gave a send the module's store keeps under `stored`. The module
/// stores a named sender's send under the JSON list `[sender, send id]`, so two senders'
/// ids never collide; the owner's sends keep their own id.
fn sent_id(stored: String) -> String {
    serde_json::from_str::<Vec<String>>(&stored)
        .ok()
        .and_then(|ids| ids.last().cloned())
        .unwrap_or(stored)
}

/// Give a log position to each send the store holds for `session` that has none yet,
/// under the send id its sender gave it ([`sent_id`]).
pub fn observe_store(state: &mut State, root: &Path, session: &str) -> Result<(), String> {
    for (stored, _) in crate::native::sends(root, session).map_err(|e| e.message)? {
        let id = (session.to_owned(), sent_id(stored));
        if !state.observed.stored.contains_key(&id) {
            let position = state.observed.next();
            state.observed.stored.insert(id, position);
        }
    }
    Ok(())
}

/// The provider's answer to a `tool.yield` `request`: `accepted` for a fixture's call,
/// once its release lets a blocked one go, and `unknown_call` for any other. Before the
/// answer takes its log position the store is read, so a send it already held is logged
/// ahead of the answer.
pub fn answer(shared: &Shared, request: &Value) -> Value {
    let mut state = shared.0.lock().unwrap();
    let Some(fixture) = by_call_key(&mut state, request) else {
        return json!({"answer": "unknown_call"});
    };
    fixture.yields.push(request.clone());
    let (session, root, blocked) = (
        fixture.session.clone(),
        fixture.root.clone(),
        fixture.blocked,
    );
    shared.1.notify_all();
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let released =
        |state: &mut State| by_call_key(state, request).is_some_and(|fixture| fixture.released);
    while blocked && !released(&mut state) && std::time::Instant::now() < deadline {
        state = shared
            .1
            .wait_timeout(state, Duration::from_millis(100))
            .unwrap()
            .0;
    }
    if let Err(error) = observe_store(&mut state, &root, &session) {
        eprintln!("KIT_CALL_YIELD_STORE_UNREAD {error}");
    }
    let position = state.observed.next();
    if let Some(fixture) = by_call_key(&mut state, request) {
        fixture.answered_at.get_or_insert(position);
    }
    shared.1.notify_all();
    json!({"answer": "accepted"})
}

/// Make the provider of the call made with `arguments` refuse a withdrawal that gives a
/// reason. False when no such call is installed.
pub fn refuse_reason(shared: &Shared, arguments: &Value) -> bool {
    let mut state = shared.0.lock().unwrap();
    let fixture = state.call_yields.get_mut(&arguments.to_string());
    fixture
        .map(|fixture| fixture.refuses_reason = true)
        .is_some()
}

/// Keep a `tool.withdraw` `request` for a fixture's call and answer it: with nothing, as the
/// provider answers every other request, or with the refusal of [`refuse_reason`].
pub fn withdrawn(shared: &Shared, request: &Value) -> Value {
    let mut state = shared.0.lock().unwrap();
    let Some(fixture) = by_call_key(&mut state, request) else {
        return json!({});
    };
    fixture.withdrawals.push(request.clone());
    if fixture.refuses_reason && request["arguments"].get("reason").is_some() {
        return json!({"code": "invalid_request", "message": "unknown field `reason`",
            "detail": {"field": cortexkit_role_tool_provider::withdraw::REASON_FIELD}});
    }
    json!({})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_yield_answer_waits_for_release_and_ends_the_call_handed_back() {
        let shared: Shared = Arc::default();
        let arguments = json!({"marker": "yield"});
        let root = tempfile::tempdir().unwrap();
        install(
            &shared,
            "cf-call_yield_x-1",
            root.path().into(),
            &arguments,
            true,
        );
        let key = arguments.to_string();
        received(
            &mut shared.0.lock().unwrap(),
            &key,
            &json!({"native_call": {"call_key": "msg/call-1"}}),
        );
        assert_eq!(ending(&shared.0.lock().unwrap(), &key), None);
        let request = json!({"name": "tool.yield",
            "arguments": {"call_key": "msg/call-1", "reason": "person_message"}});
        let answering = {
            let (shared, request) = (shared.clone(), request.clone());
            std::thread::spawn(move || answer(&shared, &request))
        };
        // Blocked: the request is kept at once, the answer waits.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while shared.0.lock().unwrap().call_yields[&key].yields.is_empty() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(Duration::from_millis(200));
        assert!(!answering.is_finished());
        assert_eq!(ending(&shared.0.lock().unwrap(), &key), None);
        release(&shared, &arguments);
        assert_eq!(answering.join().unwrap(), json!({"answer": "accepted"}));
        let state = shared.0.lock().unwrap();
        assert_eq!(ending(&state, &key), Some(true));
        assert_eq!(state.call_yields[&key].yields, vec![request]);
        assert_eq!(state.call_yields[&key].answered_at, Some(1));
    }

    #[test]
    fn a_provider_from_before_the_reason_refuses_only_a_withdrawal_with_one() {
        let shared: Shared = Arc::default();
        let arguments = json!({"marker": "withdrawn"});
        assert!(!refuse_reason(&shared, &arguments));
        let root = tempfile::tempdir().unwrap();
        let session = "cf-run_cancel_withdraw_x-1";
        install(&shared, session, root.path().into(), &arguments, false);
        received(
            &mut shared.0.lock().unwrap(),
            &arguments.to_string(),
            &json!({"native_call": {"call_key": "msg/call-1"}}),
        );
        let bare = json!({"name": "tool.withdraw", "arguments": {"call_key": "msg/call-1"}});
        let mut told = bare.clone();
        told["arguments"]["reason"] = json!("person_stopped");
        assert_eq!(withdrawn(&shared, &told), json!({}));
        assert!(refuse_reason(&shared, &arguments));
        let refusal = withdrawn(&shared, &told);
        assert_eq!(refusal["detail"]["field"], "arguments.reason", "{refusal}");
        assert_eq!(withdrawn(&shared, &bare), json!({}));
        let kept = &shared.0.lock().unwrap().call_yields[&arguments.to_string()].withdrawals;
        assert_eq!(*kept, [told.clone(), told, bare]);
    }

    #[test]
    fn a_named_senders_send_is_found_by_the_id_it_sent() {
        assert_eq!(
            sent_id(r#"["conformance-sender","send-7"]"#.to_owned()),
            "send-7"
        );
        assert_eq!(sent_id("send-8".to_owned()), "send-8");
    }

    #[test]
    fn a_released_call_never_asked_ends_on_its_result_and_strangers_are_unknown() {
        let shared: Shared = Arc::default();
        let arguments = json!({"marker": "never-asked"});
        let root = tempfile::tempdir().unwrap();
        install(
            &shared,
            "cf-call_yield_y-1",
            root.path().into(),
            &arguments,
            false,
        );
        release(&shared, &arguments);
        assert_eq!(
            ending(&shared.0.lock().unwrap(), &arguments.to_string()),
            Some(false)
        );
        assert_eq!(
            answer(
                &shared,
                &json!({"name": "tool.yield", "arguments": {"call_key": "other"}})
            ),
            json!({"answer": "unknown_call"})
        );
        withdrawn(
            &shared,
            &json!({"name": "tool.withdraw", "arguments": {"call_key": "other"}}),
        );
        assert!(shared.0.lock().unwrap().call_yields[&arguments.to_string()]
            .withdrawals
            .is_empty());
    }
}
