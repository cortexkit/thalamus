//! Permission questions end with the provider route. A restarted runner never restores them.

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::consumer::{ReverseRequestError, ReverseRequestRegistry};
use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};

const META: &str = "cortexkit/harness-permission";
const LIMIT: Duration = Duration::from_secs(24 * 60 * 60);
pub(super) const CAPABILITIES: &[&str] = &["asks_person/v1"];
/// What a provider declares whose searches follow the read rules of the caller's app.
pub(super) const READ_RULES: &str = "read-rules/v1";
/// More than a person's chats have calls at the same time.
const RULES_KEPT: usize = 256;

#[derive(Deserialize)]
struct Envelope {
    params: Request,
}

#[derive(Deserialize)]
struct Request {
    mode: String,
    message: String,
    #[serde(rename = "requestedSchema")]
    schema: Value,
    #[serde(rename = "_meta")]
    meta: Metadata,
}

#[derive(Deserialize)]
struct Metadata {
    #[serde(rename = "cortexkit/harness-permission")]
    permission: Permission,
}

#[derive(Deserialize, Serialize)]
struct Permission {
    #[serde(skip_serializing)]
    version: u64,
    #[serde(skip_serializing)]
    in_reply_to: u64,
    #[serde(skip_serializing)]
    call_key: Option<String>,
    permission: String,
    patterns: Vec<String>,
    always: Vec<String>,
    metadata: Map<String, Value>,
    exception: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    rules_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    about: Option<About>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum About {
    UnreadableCommand,
    TerminalText,
}

#[derive(Deserialize)]
pub struct Answer {
    question: String,
    message: Option<String>,
    outcome: Decision,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Decision {
    Allowed,
    DeniedByRule,
    Rejected,
    Cancelled,
    Unavailable,
}

impl Answer {
    fn response(&self) -> Value {
        let mut meta = json!({"version": 1, "outcome": self.outcome});
        if let Some(message) = &self.message {
            meta["message"] = json!(message);
        }
        let mut result = json!({"_meta": {META: meta}});
        match self.outcome {
            Decision::Allowed => {
                result["action"] = json!("accept");
                result["content"] = json!({"decision": "allow"});
            }
            Decision::DeniedByRule | Decision::Rejected => result["action"] = json!("decline"),
            Decision::Cancelled | Decision::Unavailable => result["action"] = json!("cancel"),
        }
        json!({"result": result})
    }
}

impl Request {
    fn read(body: &[u8]) -> Result<Self, ReverseRequestError> {
        let malformed = || ReverseRequestError::new("Invalid permission question.");
        let Envelope { params: request } = serde_json::from_slice(body).map_err(|_| malformed())?;
        let permission = &request.meta.permission;
        let schema = json!({
            "type": "object",
            "properties": {"decision": {"type": "string", "enum": ["allow", "deny"]}},
            "required": ["decision"],
            "additionalProperties": false,
        });
        if request.mode != "form"
            || request.message.is_empty()
            || request.schema != schema
            || permission.version != 1
            || permission.permission.is_empty()
        {
            return Err(malformed());
        }
        Ok(request)
    }

    fn display(&self, id: &str) -> Value {
        let mut value = serde_json::to_value(&self.meta.permission).expect("permission is JSON");
        value["id"] = json!(id);
        value["message"] = json!(self.message);
        value
    }
}

type Key = (String, String);

/// A call's key as the app knows it. The provider gets a lost read-only call again as
/// `<call key>#rerun-<n>` (`ToolCallRecord::provider_key_for`).
fn app_key(key: &str) -> &str {
    key.split_once("#rerun-").map_or(key, |(key, _)| key)
}

#[derive(Default)]
pub struct Book {
    calls: Mutex<HashMap<Key, Arc<Call>>>,
    /// What the app's rules say about reading files, for the calls that look through many.
    read_rules: Mutex<VecDeque<(Key, Value)>>,
    changed: watch::Sender<u64>,
}

impl Book {
    /// Keeps the read rules that the app sent with a call, for each time the call is sent.
    pub fn follow_read_rules(&self, scope: &str, key: &str, rules: Value) {
        let mut kept = self.read_rules.lock().unwrap();
        let key = (scope.to_owned(), key.to_owned());
        kept.retain(|(other, _)| *other != key);
        if kept.len() == RULES_KEPT {
            kept.pop_front();
        }
        kept.push_back((key, rules));
    }

    pub fn answer(&self, scope: &str, key: &str, answer: Answer) {
        let call = self
            .calls
            .lock()
            .unwrap()
            .get(&(scope.into(), key.into()))
            .cloned();
        if let Some(call) = call {
            call.answer(answer);
        }
    }

    pub async fn wait(&self, scope: &str, key: &str) -> Value {
        self.wait_changed(scope, key, None)
            .await
            .expect("a first question is present")
    }

    /// Wake when the app's question view is out of date. A call that has left the
    /// route wakes the ordinary result wait instead, so its result takes precedence.
    pub async fn wait_changed(&self, scope: &str, key: &str, knows: Option<&str>) -> Option<Value> {
        let mut changed = self.changed.subscribe();
        let key = (scope.into(), key.into());
        loop {
            let call = self.calls.lock().unwrap().get(&key).cloned();
            if let Some(question) = call.and_then(|call| call.question_state()) {
                if question.as_ref().and_then(|value| value["id"].as_str()) != knows {
                    return question;
                }
            }
            let _ = changed.changed().await;
        }
    }

    pub fn current(&self, scope: &str, key: &str) -> Option<Value> {
        self.calls
            .lock()
            .unwrap()
            .get(&(scope.into(), key.into()))
            .and_then(|call| call.question())
    }

    /// `follows_read_rules` says whether the route's provider reads that member of a call.
    pub(super) fn route(
        self: &Arc<Self>,
        scope: String,
        follows_read_rules: bool,
    ) -> RouteQuestions {
        RouteQuestions {
            book: self.clone(),
            scope,
            follows_read_rules,
            id: uuid::Uuid::new_v4(),
        }
    }
}

#[derive(Clone)]
pub(super) struct RouteQuestions {
    book: Arc<Book>,
    scope: String,
    follows_read_rules: bool,
    id: uuid::Uuid,
}

impl RouteQuestions {
    pub(super) fn register(&self, registry: &ReverseRequestRegistry) {
        let route = self.clone();
        registry
            .on_request_cancellable("elicitation", move |body, ctx, withdrawn| {
                let route = route.clone();
                async move {
                    if ctx.method != "elicitation/create" {
                        return Err(ReverseRequestError::new("Unsupported provider request."));
                    }
                    let request = Request::read(&body)?;
                    let (guard, answer) = route.ask(request)?;
                    let answer = guard.settle(answer, withdrawn.cancelled()).await?;
                    Ok(answer.response().to_string().into_bytes())
                }
            })
            .expect("one handler for permission questions per route");
    }

    /// The member that tells a search which files it may read, for the call `key`.
    pub(super) fn read_rules(&self, key: &str) -> Option<Value> {
        if !self.follows_read_rules {
            return None;
        }
        let kept = self.book.read_rules.lock().unwrap();
        let mut newest_first = kept.iter().rev();
        newest_first
            .find(|((scope, call), _)| *scope == self.scope && call == app_key(key))
            .map(|(_, rules)| rules.clone())
    }

    pub(super) fn start(&self, key: &str) -> Result<Running, super::Outcome> {
        let key = (self.scope.clone(), app_key(key).to_owned());
        let call = Arc::new(Call::new(self.id, self.book.changed.clone()));
        let mut calls = self.book.calls.lock().unwrap();
        match calls.entry(key.clone()) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(call.clone());
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(super::Outcome::unavailable())
            }
        }
        Ok(Running {
            book: self.book.clone(),
            call,
            key,
        })
    }

    fn ask(
        &self,
        request: Request,
    ) -> Result<(Open, oneshot::Receiver<Answer>), ReverseRequestError> {
        let request_key = request.meta.permission.call_key.as_deref().map(app_key);
        let call = {
            let calls = self.book.calls.lock().unwrap();
            let mut matching = calls.iter().filter(|((scope, key), call)| {
                scope == &self.scope
                    && call.route == self.id
                    && request_key.is_none_or(|wanted| wanted == key)
            });
            let first = matching.next().map(|(_, call)| call.clone());
            if matching.next().is_some() {
                None
            } else {
                first
            }
        };
        let Some(call) = call else {
            tracing::debug!(target: "native_tools", in_reply_to = request.meta.permission.in_reply_to,
                "the permission question did not name one running call on its route");
            return Err(ReverseRequestError::new(
                "No matching tool call is running.",
            ));
        };
        call.open_question(&request)
    }
}

pub(super) struct Running {
    book: Arc<Book>,
    pub(super) call: Arc<Call>,
    key: Key,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.call.ended.send_replace(true);
        self.book.calls.lock().unwrap().remove(&self.key);
        self.call.changed.send_modify(|n| *n = n.wrapping_add(1));
    }
}

struct Question {
    id: String,
    began: Instant,
    display: Value,
    answer: oneshot::Sender<Answer>,
}

struct Open {
    call: Arc<Call>,
    id: String,
    expires: Instant,
}

impl Open {
    async fn settle(
        self,
        answer: oneshot::Receiver<Answer>,
        withdrawn: impl std::future::Future<Output = ()>,
    ) -> Result<Answer, ReverseRequestError> {
        let mut ended = self.call.ended.subscribe();
        tokio::select! {
            biased;
            _ = withdrawn => Err(ReverseRequestError::new("The question was withdrawn.")),
            _ = ended.wait_for(|ended| *ended) => Err(ReverseRequestError::new("The tool call ended.")),
            answer = answer => answer.map_err(|_| ReverseRequestError::new("The tool call ended.")),
            _ = tokio::time::sleep_until(self.expires) => {
                self.call.close_question(&self.id);
                Ok(Answer { question: self.id.clone(), message: None, outcome: Decision::Unavailable })
            }
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        // The SDK drops the handler when the provider takes back its question.
        self.call.close_question(&self.id);
    }
}

#[derive(Default)]
struct State {
    question: Option<Question>,
    paused: Vec<(Instant, Instant)>,
}

pub(super) struct Call {
    route: uuid::Uuid,
    start: Instant,
    state: Mutex<State>,
    timing: watch::Sender<u64>,
    changed: watch::Sender<u64>,
    ended: watch::Sender<bool>,
}

impl Call {
    fn new(route: uuid::Uuid, changed: watch::Sender<u64>) -> Self {
        Self {
            route,
            start: Instant::now(),
            state: Mutex::default(),
            timing: watch::Sender::default(),
            changed,
            ended: watch::Sender::default(),
        }
    }

    fn notify(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
        self.timing.send_modify(|n| *n = n.wrapping_add(1));
    }

    fn question(&self) -> Option<Value> {
        self.question_state().flatten()
    }

    fn question_state(&self) -> Option<Option<Value>> {
        let state = self.state.lock().unwrap();
        (!*self.ended.borrow()).then(|| state.question.as_ref().map(|open| open.display.clone()))
    }

    fn open_question(
        self: &Arc<Self>,
        request: &Request,
    ) -> Result<(Open, oneshot::Receiver<Answer>), ReverseRequestError> {
        let mut state = self.state.lock().unwrap();
        if *self.ended.borrow() {
            return Err(ReverseRequestError::new("The tool call ended."));
        }
        if state.question.is_some() {
            return Err(ReverseRequestError::new(
                "The tool call already has an open question.",
            ));
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let began = Instant::now();
        let (answer, waiting) = oneshot::channel();
        state.question = Some(Question {
            display: request.display(&id),
            id: id.clone(),
            began,
            answer,
        });
        self.notify();
        Ok((
            Open {
                call: self.clone(),
                id,
                expires: began + LIMIT,
            },
            waiting,
        ))
    }

    fn close_question(&self, id: &str) -> Option<Question> {
        let mut state = self.state.lock().unwrap();
        let open = Self::take_question(&mut state, id)?;
        self.notify();
        Some(open)
    }

    fn answer(&self, answer: Answer) {
        let mut state = self.state.lock().unwrap();
        if *self.ended.borrow()
            || state
                .question
                .as_ref()
                .is_some_and(|open| open.began.elapsed() >= LIMIT)
        {
            return;
        }
        if let Some(open) = Self::take_question(&mut state, &answer.question) {
            let _ = open.answer.send(answer);
            self.notify();
        }
    }

    fn take_question(state: &mut State, id: &str) -> Option<Question> {
        if state.question.as_ref().is_none_or(|open| open.id != id) {
            return None;
        }
        let open = state.question.take()?;
        state.paused.push((open.began, Instant::now()));
        Some(open)
    }

    // Measure both clocks in active time. Progress received during a pause cannot
    // reset the silence budget that was left when the question arrived.
    fn deadline(
        &self,
        budget: Duration,
        silence: Option<(Duration, Option<Instant>)>,
        last: &mut Duration,
    ) -> Option<Instant> {
        let state = self.state.lock().unwrap();
        let paused_before = |at| -> Option<Duration> {
            if state.question.as_ref().is_some_and(|open| at >= open.began) {
                return None;
            }
            let mut duration = Duration::ZERO;
            for &(start, end) in &state.paused {
                if at < start {
                    break;
                }
                if at < end {
                    return None;
                }
                duration += end - start;
            }
            Some(duration)
        };
        let span = if let Some((limit, progress)) = silence {
            if let Some((progress, paused)) =
                progress.and_then(|at| paused_before(at).map(|p| (at, p)))
            {
                *last = (*last).max(
                    progress
                        .saturating_duration_since(self.start)
                        .saturating_sub(paused),
                );
            }
            budget.min(*last + limit)
        } else {
            budget
        };
        let now = Instant::now();
        Some(self.start + paused_before(now)? + span)
    }
}

pub(super) async fn timed_out(
    call: &Call,
    budget: Duration,
    mut progress: Option<subc_client_rs::consumer::CallProgress>,
) {
    let mut time = call.timing.subscribe();
    let mut last = Duration::ZERO;
    let mut receive = progress.is_some();
    loop {
        let stamp = progress
            .as_ref()
            .map(|progress| (super::subc_route::SILENCE, progress.last_frame_at()));
        let deadline = call.deadline(budget, stamp, &mut last);
        tokio::select! {
            biased;
            _ = time.changed() => {},
            _ = async { tokio::time::sleep_until(deadline.expect("active deadline")).await }, if deadline.is_some() => {
                let stamp = progress.as_ref().map(|progress| (super::subc_route::SILENCE, progress.last_frame_at()));
                if call.deadline(budget, stamp, &mut last).is_some_and(|until| until <= Instant::now()) {
                    return;
                }
            },
            result = async { progress.as_mut().expect("progress receiver").next().await }, if receive => {
                receive = result.is_some();
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(key: Option<&str>) -> Request {
        let mut value = json!({
            "method": "elicitation/create",
            "params": {
                "mode": "form", "message": "Change src/a.rs?",
                "requestedSchema": {"type": "object", "properties": {"decision": {"type": "string", "enum": ["allow", "deny"]}}, "required": ["decision"], "additionalProperties": false},
                "_meta": {META: {"version": 1, "in_reply_to": 23, "permission": "edit", "patterns": ["src/a.rs"], "always": ["*"], "metadata": {"filepath": "src/a.rs"}, "exception": false}},
            },
        });
        if let Some(key) = key {
            value["params"]["_meta"][META]["call_key"] = json!(key);
        }
        Request::read(value.to_string().as_bytes()).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn sequential_questions_pause_reply_clock_and_scope_answers_to_the_current_question() {
        let book = Arc::new(Book::default());
        let route = book.route("chat".into(), true);
        let running = route.start("one").unwrap();
        let deadline = timed_out(&running.call, Duration::from_secs(10), None);
        tokio::pin!(deadline);
        tokio::time::advance(Duration::from_secs(4)).await;
        let (first, answer) = route.ask(request(None)).unwrap();
        let shown = book.wait("chat", "one").await;
        assert_eq!(
            shown,
            json!({"id": first.id, "message": "Change src/a.rs?", "permission": "edit", "patterns": ["src/a.rs"], "always": ["*"], "metadata": {"filepath": "src/a.rs"}, "exception": false})
        );
        tokio::time::advance(Duration::from_secs(100)).await;
        assert!(futures_util::poll!(&mut deadline).is_pending());
        assert!(route.ask(request(None)).is_err());
        book.answer(
            "chat",
            "one",
            Answer {
                question: first.id.clone(),
                message: None,
                outcome: Decision::Allowed,
            },
        );
        assert_eq!(
            answer.await.unwrap().response(),
            json!({"result":{"action":"accept","content":{"decision":"allow"},"_meta":{"cortexkit/harness-permission":{"version":1,"outcome":"allowed"}}}})
        );
        drop(first);
        tokio::time::advance(Duration::from_secs(2)).await;

        let (second, mut answer) = route.ask(request(Some("one"))).unwrap();
        book.answer(
            "other-chat",
            "one",
            Answer {
                question: second.id.clone(),
                message: None,
                outcome: Decision::Allowed,
            },
        );
        assert!(answer.try_recv().is_err());
        let rejected = Answer {
            question: second.id.clone(),
            message: Some("not that file".into()),
            outcome: Decision::Rejected,
        };
        book.answer("chat", "one", rejected);
        book.answer(
            "chat",
            "one",
            Answer {
                question: second.id.clone(),
                message: None,
                outcome: Decision::Allowed,
            },
        );
        assert_eq!(
            answer.await.unwrap().response(),
            json!({"result":{"action":"decline","_meta":{"cortexkit/harness-permission":{"version":1,"outcome":"rejected","message":"not that file"}}}})
        );
        drop(second);
        tokio::time::advance(Duration::from_secs(3)).await;
        assert!(futures_util::poll!(&mut deadline).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        deadline.await;
    }

    #[tokio::test]
    async fn a_lost_read_only_call_keeps_its_question_and_rules_when_it_is_sent_again() {
        let book = Arc::new(Book::default());
        let rules = json!({"version": 1, "rules": [{"resource": "*.env", "effect": "ask"}]});
        book.follow_read_rules("chat", "m/one", rules.clone());
        let route = book.route("chat".into(), true);
        for key in ["m/one", "m/one#rerun-1"] {
            assert_eq!(route.read_rules(key), Some(rules.clone()), "{key}");
            let _running = route.start(key).unwrap();
            let (question, _answer) = route.ask(request(Some(key))).unwrap();
            assert_eq!(book.wait("chat", "m/one").await["id"], question.id, "{key}");
        }
        assert_eq!(route.read_rules("m/other"), None);
        assert_eq!(
            book.route("other".into(), true).read_rules("m/one"),
            None,
            "another chat's call"
        );
        assert_eq!(
            book.route("chat".into(), false).read_rules("m/one"),
            None,
            "a provider that doesn't know them"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn withdrawal_restores_the_silence_budget_and_fallback_stays_on_its_route() {
        let book = Arc::new(Book::default());
        let route = book.route("chat".into(), true);
        let one = route.start("one").unwrap();
        let other_route = book.route("chat".into(), true);
        let _other = other_route.start("other").unwrap();
        assert!(route.ask(request(Some("other"))).is_err());
        let now = Instant::now();
        tokio::time::advance(Duration::from_secs(1)).await;
        let (question, answer) = route.ask(request(None)).unwrap();
        tokio::time::advance(Duration::from_secs(100)).await;
        let mut last = Duration::ZERO;
        let timeout = Duration::from_secs(3);
        assert_eq!(
            one.call.deadline(
                Duration::from_secs(120),
                Some((timeout, Some(now))),
                &mut last
            ),
            None
        );
        let inside_pause = Instant::now() - Duration::from_secs(1);
        drop(question);
        assert!(answer.await.is_err());
        assert!(one.call.question().is_none());
        assert_eq!(
            one.call.deadline(
                Duration::from_secs(120),
                Some((timeout, Some(inside_pause))),
                &mut last
            ),
            Some(Instant::now() + Duration::from_secs(2))
        );
        let _two = route.start("two").unwrap();
        assert!(route.ask(request(None)).is_err());
        assert!(route.ask(request(Some("two"))).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn twenty_four_hours_closes_only_the_question_and_never_accepts() {
        let book = Arc::new(Book::default());
        let route = book.route("chat".into(), true);
        let running = route.start("one").unwrap();
        let (open, answer) = route.ask(request(None)).unwrap();
        let id = open.id.clone();
        let answer = open.settle(answer, std::future::pending());
        tokio::pin!(answer);
        tokio::time::advance(LIMIT - Duration::from_secs(1)).await;
        assert!(futures_util::poll!(&mut answer).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        book.answer(
            "chat",
            "one",
            Answer {
                question: id,
                message: None,
                outcome: Decision::Allowed,
            },
        );
        let reply = answer.await.unwrap().response();
        assert_eq!(
            reply,
            json!({"result":{"action":"cancel","_meta":{"cortexkit/harness-permission":{"version":1,"outcome":"unavailable"}}}})
        );
        assert!(running.call.question().is_none());
        assert!(route.ask(request(None)).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_known_question_survives_two_wait_slices_and_withdrawal_wakes_the_next_wait() {
        let book = Arc::new(Book::default());
        let route = book.route("chat".into(), true);
        let _running = route.start("one").unwrap();
        let (open, _answer) = route.ask(request(None)).unwrap();
        let id = open.id.clone();
        let slice = Duration::from_secs(50);
        for _ in 0..2 {
            assert!(
                tokio::time::timeout(slice, book.wait_changed("chat", "one", Some(&id)))
                    .await
                    .is_err()
            );
            assert_eq!(book.current("chat", "one").unwrap()["id"], id);
        }
        let waiting = book.wait_changed("chat", "one", Some(&id));
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(open);
        assert_eq!(
            futures_util::poll!(&mut waiting),
            std::task::Poll::Ready(None)
        );
    }
}
