use super::*;
use crate::catalog_trust::{Held, TrustRefusal};
use crate::claude_code::gateway::{
    credential::Account,
    tests::{provider, FakeVault, Reply, ONE},
    Admission, AdmittedRun, HostedSession,
};
use async_trait::async_trait;
use cortexkit_role_llm_runner::cache::{Hours, Ttl};

mod spending;

/// The hour `ttl: long` gives the gateway's cache markers.
const LONG_MS: u64 = 3_600_000;
use hyper::HeaderMap;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicU64},
};

/// The request a warm resends, as Claude Code wrote it: a cache marker on the last
/// message, adaptive thinking, streaming.
const BODY: &str = r#"{"model":"claude-opus-5-5","max_tokens":32000,"system":[{"type":"text","text":"sys"}],"messages":[{"role":"user","content":[{"type":"text","text":"hi","cache_control":{"type":"ephemeral","ttl":"1h"}}]}],"thinking":{"type":"adaptive"},"stream":true}"#;

#[test]
fn a_warm_changes_only_the_members_that_limit_the_answer() {
    let warm = warm_body(BODY.as_bytes()).unwrap();
    assert_eq!(
        String::from_utf8(warm).unwrap(),
        r#"{"model":"claude-opus-5-5","max_tokens":0,"system":[{"type":"text","text":"sys"}],"messages":[{"role":"user","content":[{"type":"text","text":"hi","cache_control":{"type":"ephemeral","ttl":"1h"}}]}],"thinking":{"type":"adaptive"}}"#
    );
    // A fixed budget can't fit in no output; an output format asks for an answer.
    let fixed = r#"{"stream":true,"thinking":{"type":"enabled","budget_tokens":4000},"messages":[],"output_config":{"format":{"type":"json"}},"max_tokens":10}"#;
    assert_eq!(
        String::from_utf8(warm_body(fixed.as_bytes()).unwrap()).unwrap(),
        r#"{"messages":[],"max_tokens":0}"#
    );
    let effort_only = r#"{"messages":[],"output_config":{"effort":"high"}}"#;
    assert_eq!(
        String::from_utf8(warm_body(effort_only.as_bytes()).unwrap()).unwrap(),
        r#"{"messages":[],"output_config":{"effort":"high"},"max_tokens":0}"#
    );
}

#[test]
fn auto_stops_before_its_warms_cost_one_rewrite() {
    // A cache read costs 0.1 of input, a write 1.25 (5 minutes) or 2 (an hour).
    assert!(affordable(12, SHORT_MS));
    assert!(!affordable(13, SHORT_MS));
    assert!(affordable(19, LONG_MS));
    assert!(!affordable(20, LONG_MS));
}

#[test]
fn an_hours_window_is_half_open_and_may_cross_midnight() {
    // A day at midnight UTC, then the given hour and minute.
    let at = |hour: u64, minute: u64| 1_764_892_800_000 + (hour * 60 + minute) * 60_000;
    let night = Hours::new("22:00", "06:00", "Etc/UTC");
    assert_eq!(in_hours(&night, at(23, 0)), Some(true));
    assert_eq!(in_hours(&night, at(5, 59)), Some(true));
    assert_eq!(in_hours(&night, at(6, 0)), Some(false));
    assert_eq!(in_hours(&night, at(12, 0)), Some(false));
    let day = Hours::new("09:00", "17:00", "Etc/UTC");
    assert_eq!(in_hours(&day, at(9, 0)), Some(true));
    assert_eq!(in_hours(&day, at(17, 0)), Some(false));
    assert_eq!(
        in_hours(&Hours::new("09:00", "17:00", "Nowhere/City"), at(10, 0)),
        None
    );
}

/// What the warmer asks of the module about a session.
#[derive(Default)]
struct Sessions {
    policy: Mutex<Option<Cache>>,
    ended: AtomicBool,
    held: AtomicBool,
    ungranted_warm_account: AtomicBool,
    /// Whether the session's run is in progress, for `tool_waits`.
    running: AtomicBool,
    /// The run ends right after the next look at it.
    ends_when_seen: AtomicBool,
    dir: Mutex<Option<PathBuf>>,
    root: Mutex<Option<PathBuf>>,
    reports: Mutex<Vec<Value>>,
    billed: Mutex<Vec<Value>>,
    billed_runs: Mutex<Vec<Option<String>>>,
    /// The trust id the model catalog is read under now; without one, nothing is checked.
    catalog: Mutex<Option<String>>,
    /// The question that the store doesn't answer now: 0 for whether the session can be warmed,
    /// 1 for its cache request, 2 for its run.
    unread: Mutex<Option<usize>>,
    /// What happens while a request waits for the check of its model catalog.
    during_check: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// What the spending limits answer, once each time.
    spend: Mutex<Option<WarmSpend>>,
    /// What happened to budget holds, in order.
    spending: Mutex<Vec<String>>,
}

impl Sessions {
    fn read(&self, question: usize) -> Result<(), NotRead> {
        match *self.unread.lock().unwrap() {
            Some(unread) if unread == question => Err(NotRead),
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl GatewaySessions for Sessions {
    async fn check_catalog(&self, held: &Held) -> Result<(), TrustRefusal> {
        if let Some(happens) = self.during_check.lock().unwrap().take() {
            happens();
        }
        let current = self.catalog.lock().unwrap().clone();
        if current.is_none() || *held == Held::Data(current) {
            Ok(())
        } else {
            Err(TrustRefusal::Changed)
        }
    }

    fn session(&self, _claude_session_id: &str) -> Option<HostedSession> {
        None
    }
    fn admitted_run(&self, _: &str) -> Result<Option<AdmittedRun>, &'static str> {
        Ok(None)
    }
    async fn account_for(&self, _: &str, _: &str, _: &str, _: u64) -> Admission {
        Admission::NoRouter
    }

    async fn main_account_for(
        &self,
        session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission {
        self.account_for(session_ref, provider, model, hold_wait_max_s)
            .await
    }

    async fn spend_gate(
        &self,
        _session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        _credential_id: Option<&str>,
    ) -> crate::claude_code::spend_gate::Answer {
        crate::claude_code::spend_gate::Answer::Forward { step_token: None }
    }

    fn spend_paused(&self, _session_ref: &str) {}

    async fn route_account(&self, _session_ref: &str, _request: Value) -> Value {
        Value::Null
    }
    async fn bill_attempt(&self, _session_ref: &str, report: Value, run_id: Option<&str>) {
        self.billed_runs
            .lock()
            .unwrap()
            .push(run_id.map(str::to_owned));
        self.billed.lock().unwrap().push(report);
    }
    fn warm_policy(&self, _session_ref: &str) -> Result<Option<Cache>, NotRead> {
        self.read(1)?;
        Ok(self.policy.lock().unwrap().clone())
    }
    fn warmable(&self, _session_ref: &str) -> Result<bool, NotRead> {
        self.read(0)?;
        Ok(!self.ended.load(Ordering::SeqCst))
    }
    fn warm_held(&self, _session_ref: &str) -> bool {
        self.held.load(Ordering::SeqCst)
    }
    fn warm_account_allowed(
        &self,
        _session_ref: &str,
        _model: &str,
        _account: &str,
        _credential: &str,
    ) -> bool {
        !self.ungranted_warm_account.load(Ordering::SeqCst)
    }
    fn warm_run(&self, _session_ref: &str) -> Result<Option<String>, NotRead> {
        self.read(2)?;
        let ends = self.ends_when_seen.swap(false, Ordering::SeqCst);
        let running = match ends {
            true => self.running.swap(false, Ordering::SeqCst),
            false => self.running.load(Ordering::SeqCst),
        };
        Ok(running.then(|| "tool-run".to_owned()))
    }
    async fn warm_spend(
        &self,
        _session_ref: &str,
        choice: &crate::routing::Choice,
        _provider: &str,
        model: &str,
        cached_tokens: Option<u64>,
    ) -> WarmSpend {
        self.spending.lock().unwrap().push(format!(
            "asked {} {model} {}",
            choice.credential_id,
            cached_tokens.unwrap()
        ));
        self.spend.lock().unwrap().take().unwrap()
    }
    fn warm_over(&self, _session_ref: &str, hold: &crate::routing::PlacedHold) {
        let back = format!("gave back {}", hold.hold_id);
        self.spending.lock().unwrap().push(back);
    }
    async fn bill_warm(
        &self,
        session_ref: &str,
        report: Value,
        run_id: Option<&str>,
        admission_id: Option<&str>,
    ) {
        if let Some(id) = admission_id {
            self.spending.lock().unwrap().push(format!("billed {id}"));
        }
        self.bill_attempt(session_ref, report, run_id).await;
    }
    fn warm_report(&self, _session_ref: &str, report: Value) {
        self.reports.lock().unwrap().push(report);
    }
    fn warm_dir(&self, _session_ref: &str) -> Option<PathBuf> {
        self.dir.lock().unwrap().clone()
    }
    fn warm_root(&self) -> Option<PathBuf> {
        self.root.lock().unwrap().clone()
    }
}

const SESSION: &str = "ses_warm";
const START_MS: u64 = 1_764_892_800_000;

struct Rig {
    warmer: Arc<Warmer>,
    sessions: Arc<Sessions>,
    provider: crate::claude_code::gateway::tests::Provider,
    clock: Arc<AtomicU64>,
    folder: tempfile::TempDir,
}

fn policy(mode: KeepWarm, ttl: Ttl) -> Cache {
    let mut cache = Cache::new();
    cache.ttl = Some(ttl);
    cache.keep_warm = Some(mode);
    cache
}

async fn rig(mode: KeepWarm) -> Rig {
    let provider = provider().await;
    let sessions = Arc::new(Sessions::default());
    *sessions.policy.lock().unwrap() = Some(policy(mode, Ttl::Long));
    let folder = tempfile::tempdir().unwrap();
    let dir = folder.path().join(SESSION);
    std::fs::create_dir(&dir).unwrap();
    *sessions.dir.lock().unwrap() = Some(dir);
    *sessions.root.lock().unwrap() = Some(folder.path().to_owned());
    let clock = Arc::new(AtomicU64::new(START_MS));
    let now = clock.clone();
    let warmer = Warmer::with_clock(
        sessions.clone(),
        Arc::new(Vault::new(Arc::new(FakeVault::new()))),
        Arc::new(
            forward::Sender::new(forward::Upstream::plain_http(&provider.authority).unwrap())
                .unwrap(),
        ),
        Arc::default(),
        Box::new(move || now.load(Ordering::SeqCst)),
    );
    Rig {
        warmer,
        sessions,
        provider,
        clock,
        folder,
    }
}

fn request() -> Arc<KeptRequest> {
    request_on(None)
}

fn request_on(routing: Option<crate::routing::Choice>) -> Arc<KeptRequest> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "anthropic-beta",
        HeaderValue::from_static("oauth-2025-04-20"),
    );
    Arc::new(KeptRequest::new(
        Bytes::from_static(BODY.as_bytes()),
        &headers,
        "/v1/messages?beta=true",
        "claude-opus-5-5",
        START_MS,
        Account {
            credential_id: ONE.to_owned(),
            account_id: "acct-1".to_owned(),
            // A plan on the record never becomes a charge basis on the warm's payer row.
            plan_tier: Some("max_20x".to_owned()),
            routing,
        },
    ))
}

fn read_cache() -> Usage {
    Usage {
        cache_read_input_tokens: Some(100_000),
        ..Usage::default()
    }
}

fn answer(read: u64) -> Reply {
    Reply {
        status: 200,
        headers: vec![("content-type", "application/json".into())],
        body: json!({"id":"msg_warm", "type":"message", "content":[],
            "usage":{"input_tokens":3, "output_tokens":0, "cache_read_input_tokens":read,
                "cache_creation_input_tokens":0}})
        .to_string()
        .into_bytes(),
    }
}

impl Rig {
    fn generation(&self) -> u64 {
        self.warmer.targets.lock().unwrap()[SESSION].generation
    }

    fn clock_of(&self) -> Option<Clock> {
        self.warmer
            .targets
            .lock()
            .unwrap()
            .get(SESSION)
            .map(|target| target.clock.clone())
    }

    /// The warm due now, run to its end.
    async fn fire(&self) {
        let generation = self.generation();
        self.warmer
            .clone()
            .fire(SESSION.to_owned(), generation)
            .await;
    }

    fn set_clock(&self, clock: Clock) {
        self.warmer
            .targets
            .lock()
            .unwrap()
            .get_mut(SESSION)
            .unwrap()
            .clock = clock;
    }

    fn reasons(&self) -> Vec<Value> {
        self.sessions
            .reports
            .lock()
            .unwrap()
            .iter()
            .filter(|report| report["kind"] == "cache_warm_stopped")
            .map(|report| report["reason"].clone())
            .collect()
    }
}

#[tokio::test]
async fn a_due_warm_resends_the_last_request_and_keeps_the_cache() {
    let rig = rig(KeepWarm::Auto).await;
    rig.warmer.real(SESSION, request(), &read_cache());
    let armed = rig.clock_of().unwrap();
    assert_eq!(armed.ttl_ms, LONG_MS);
    assert_eq!(armed.expires_at_ms, START_MS + LONG_MS);
    // Five minutes before an hour's cache expires.
    assert_eq!(armed.due(), START_MS + LONG_MS - LEAD_MAX_MS);

    rig.clock.store(armed.due(), Ordering::SeqCst);
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(answer(100_000));
    rig.fire().await;

    {
        let received = rig.provider.received.lock().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].path, "/v1/messages?beta=true");
        assert_eq!(received[0].body, warm_body(BODY.as_bytes()).unwrap());
        assert_eq!(received[0].headers["accept-encoding"], "identity");
    }
    let kept = rig.clock_of().unwrap();
    assert_eq!(kept.warms, 1);
    assert_eq!(kept.expires_at_ms, armed.due() + LONG_MS);
    let reports = rig.sessions.reports.lock().unwrap().clone();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0]["kind"], "cache_touch");
    assert_eq!(reports[0]["source"], "warm");
    assert_eq!(reports[0]["ttl_ms"], LONG_MS);
    // A warm is billed as its own row, with the counts the provider reported.
    tokio::task::yield_now().await;
    let billed = rig.sessions.billed.lock().unwrap().clone();
    assert_eq!(billed.len(), 1);
    assert_eq!(billed[0]["request_kind"], "keep_warm");
    assert_eq!(billed[0]["outcome"], "completed");
    assert_eq!(billed[0]["credential_id"], ONE);
    assert!(billed[0].get("charge_basis").is_none(), "{}", billed[0]);
    assert_eq!(*rig.sessions.billed_runs.lock().unwrap(), [None]);
    assert_eq!(billed[0]["usage"]["cache_read"], 100_000);
    assert_eq!(
        billed[0]["cache"],
        json!({"ttl_ms": LONG_MS, "warming": {"on": true}})
    );
    // With THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES set, the row the runner's intake makes of
    // this report is written there whole, as the sample of a Claude Code keep-warm row.
    if let Some(dir) = std::env::var_os("THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES") {
        let row = crate::runner::stopped_usage_samples::intake_row(
            &billed[0],
            "claude-code",
            "6f1c2a4e-0000-4000-8000-000000000001",
        )
        .await;
        assert!(row["charge_basis"].is_null(), "{row}");
        assert_eq!(row["auth_selection"], ONE);
        crate::runner::stopped_usage_samples::write_sample(dir, "claude-code-keep-warm.json", &row);
    }
}

#[tokio::test]
async fn each_mode_stops_by_its_own_rule() {
    // `auto`: the next warm would cost a rewrite.
    let rig = rig(KeepWarm::Auto).await;
    rig.warmer.real(SESSION, request(), &read_cache());
    let armed = rig.clock_of().unwrap();
    rig.set_clock(Clock {
        warms: 19,
        ..armed.clone()
    });
    rig.clock.store(armed.due(), Ordering::SeqCst);
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("cost-cap")]);
    assert!(rig.clock_of().is_none());
    assert!(rig.provider.received.lock().unwrap().is_empty());

    // `always`: 24 warms without a real request.
    let rig = rig_with(KeepWarm::Always).await;
    rig.set_clock(Clock {
        warms: 24,
        ..rig.clock_of().unwrap()
    });
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("count-cap")]);

    // `hours`: outside its window.
    let rig = rig_with(KeepWarm::Hours).await;
    let mut cache = policy(KeepWarm::Hours, Ttl::Long);
    cache.hours = Some(Hours::new("00:00", "00:01", "Etc/UTC"));
    *rig.sessions.policy.lock().unwrap() = Some(cache);
    rig.set_clock(Clock {
        warms: 1,
        ..rig.clock_of().unwrap()
    });
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("outside-hours")]);
}

#[tokio::test]
async fn tool_waits_warms_only_while_the_run_is_in_progress() {
    // The run waits on a tool call: the warm goes out, as under `auto`.
    let rig = rig_with(KeepWarm::ToolWaits).await;
    rig.sessions.running.store(true, Ordering::SeqCst);
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(answer(100_000));
    rig.fire().await;
    assert_eq!(rig.provider.received.lock().unwrap().len(), 1);
    let kept = rig.clock_of().unwrap();
    assert_eq!(kept.warms, 1);
    tokio::task::yield_now().await;
    assert_eq!(
        *rig.sessions.billed_runs.lock().unwrap(),
        [Some("tool-run".into())]
    );
    // The run ended: the next due warm stops, and the runner is told why.
    rig.sessions.running.store(false, Ordering::SeqCst);
    rig.clock.store(kept.due(), Ordering::SeqCst);
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("run-ended")]);
    assert!(rig.clock_of().is_none());
    assert_eq!(rig.provider.received.lock().unwrap().len(), 1);

    // A run that ended before its first warm stops silently: it never warmed.
    let rig = rig_with(KeepWarm::ToolWaits).await;
    rig.fire().await;
    assert!(rig.reasons().is_empty());
    assert!(rig.clock_of().is_none());
    assert!(rig.provider.received.lock().unwrap().is_empty());

    // A wait is capped as `auto` is, by the warms since the request before it.
    let rig = rig_with(KeepWarm::ToolWaits).await;
    rig.sessions.running.store(true, Ordering::SeqCst);
    rig.set_clock(Clock {
        warms: 19,
        ..rig.clock_of().unwrap()
    });
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("cost-cap")]);
}

/// The account is asked for after the first look at the run, and that can take a while.
#[tokio::test]
async fn a_warm_whose_run_ends_before_it_goes_out_is_not_sent() {
    let rig = rig_with(KeepWarm::ToolWaits).await;
    rig.set_clock(Clock {
        warms: 1,
        ..rig.clock_of().unwrap()
    });
    rig.sessions.running.store(true, Ordering::SeqCst);
    rig.sessions.ends_when_seen.store(true, Ordering::SeqCst);
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("run-ended")]);
    assert!(rig.clock_of().is_none());
    assert!(rig.provider.received.lock().unwrap().is_empty());
    tokio::task::yield_now().await;
    assert!(rig.sessions.billed.lock().unwrap().is_empty());
}

/// The model catalog is checked last before a warm goes out, and that can wait as well.
#[tokio::test]
async fn a_session_hold_suppresses_warming_without_losing_the_request() {
    let rig = rig_with(KeepWarm::Auto).await;
    let sessions = rig.sessions.clone();
    *rig.sessions.during_check.lock().unwrap() = Some(Box::new(move || {
        sessions.held.store(true, Ordering::SeqCst);
    }));
    rig.fire().await;
    assert!(rig.provider.received.lock().unwrap().is_empty());
    assert_eq!(rig.clock_of().unwrap().retries, 0);
    rig.fire().await;
    assert!(rig.provider.received.lock().unwrap().is_empty());
    rig.sessions.held.store(false, Ordering::SeqCst);
    rig.fire().await;
    assert_eq!(rig.provider.received.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn routing_decision_warm_skips_an_account_no_longer_granted() {
    let rig = rig_with(KeepWarm::Auto).await;
    let sessions = rig.sessions.clone();
    *rig.sessions.during_check.lock().unwrap() = Some(Box::new(move || {
        sessions
            .ungranted_warm_account
            .store(true, Ordering::SeqCst);
    }));
    rig.fire().await;
    assert!(rig.provider.received.lock().unwrap().is_empty());
    assert!(rig.reasons().is_empty());
    assert_eq!(rig.clock_of().unwrap().retries, 0);
}

#[tokio::test]
async fn a_warm_overtaken_while_its_catalog_is_checked_is_not_sent() {
    // Its run ended.
    let rig = rig_with(KeepWarm::ToolWaits).await;
    rig.sessions.running.store(true, Ordering::SeqCst);
    let sessions = rig.sessions.clone();
    *rig.sessions.during_check.lock().unwrap() = Some(Box::new(move || {
        sessions.running.store(false, Ordering::SeqCst)
    }));
    rig.fire().await;
    assert!(rig.clock_of().is_none());
    assert!(rig.provider.received.lock().unwrap().is_empty());

    // A real request was answered and began the warming anew.
    let rig = rig_with(KeepWarm::Auto).await;
    let warmer = rig.warmer.clone();
    *rig.sessions.during_check.lock().unwrap() = Some(Box::new(move || {
        warmer.real(SESSION, request(), &read_cache())
    }));
    rig.fire().await;
    assert!(rig.provider.received.lock().unwrap().is_empty());
    let clock = rig.clock_of().unwrap();
    assert_eq!((clock.warms, clock.retries), (0, 0));
}

/// The answer to a real request can take longer to read than the cache lives. The provider
/// touched the cache when it took that request, so nothing has to be warmed beside it.
#[tokio::test]
async fn no_warm_goes_out_while_a_real_answer_is_read() {
    let rig = rig_with(KeepWarm::Auto).await;
    let now = rig.clock.load(Ordering::SeqCst);
    rig.set_clock(Clock {
        expires_at_ms: now + MARGIN_MS + 1_000,
        ..rig.clock_of().unwrap()
    });
    let sending = rig.warmer.kept.sending(|_| true, SESSION, START_MS);
    let answering = sending.answering();
    sending.keep(Arc::into_inner(request()).unwrap());
    rig.fire().await;
    assert!(rig.provider.received.lock().unwrap().is_empty());
    let clock = rig.clock_of().unwrap();
    assert_eq!(clock.expires_at_ms, START_MS + clock.ttl_ms);

    // The answer broke off, so it began no warming of its own.
    drop(answering);
    rig.fire().await;
    assert_eq!(rig.provider.received.lock().unwrap().len(), 1);
}

/// Everything before the send takes time, and the cache may be gone by then.
#[tokio::test]
async fn a_warm_that_is_ready_too_late_is_not_sent() {
    let rig = rig_with(KeepWarm::Auto).await;
    let now = rig.clock.load(Ordering::SeqCst);
    rig.set_clock(Clock {
        warms: 1,
        expires_at_ms: now + MARGIN_MS + 1_000,
        ..rig.clock_of().unwrap()
    });
    let time = rig.clock.clone();
    *rig.sessions.during_check.lock().unwrap() = Some(Box::new(move || {
        time.fetch_add(2_000, Ordering::SeqCst);
    }));
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("deadline-missed")]);
    assert!(rig.provider.received.lock().unwrap().is_empty());
}

/// The provider sends the answer's headers and never its body.
#[tokio::test]
async fn a_warm_whose_answer_stalls_ends_and_is_billed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let provider = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 4096];
        assert!(stream.read(&mut request).await.unwrap() > 0);
        let head =
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 900\r\n\r\n{";
        stream.write_all(head.as_bytes()).await.unwrap();
        // Until the gateway gives up and closes the connection.
        while stream.read(&mut request).await.is_ok_and(|read| read > 0) {}
    });
    let rig = rig_with(KeepWarm::Auto).await;
    let warmer = Warmer::with_clock(
        rig.sessions.clone(),
        Arc::new(Vault::new(Arc::new(FakeVault::new()))),
        Arc::new(forward::Sender::new(forward::Upstream::plain_http(&authority).unwrap()).unwrap()),
        Arc::default(),
        Box::new({
            let clock = rig.clock.clone();
            move || clock.load(Ordering::SeqCst)
        }),
    );
    warmer.real(SESSION, request(), &read_cache());
    let generation = warmer.targets.lock().unwrap()[SESSION].generation;
    let due = warmer.targets.lock().unwrap()[SESSION].clock.due();
    rig.clock.store(due, Ordering::SeqCst);
    let fired = warmer.clone().fire(SESSION.to_owned(), generation);
    let limit = Duration::from_secs(20);
    tokio::time::timeout(limit, fired).await.unwrap();
    tokio::time::timeout(limit, provider)
        .await
        .unwrap()
        .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(rig.sessions.billed.lock().unwrap().len(), 1);
    // Nobody knows whether the cache was kept, so the warm is tried again.
    let clock = warmer.targets.lock().unwrap()[SESSION].clock.clone();
    assert_eq!((clock.warms, clock.retries), (0, 1));
}

/// The store can't be read for a moment when a warm is due. That says nothing about the session,
/// so no warm goes out and none is given up: the next look finds everything as it was.
#[tokio::test]
async fn a_store_that_cannot_be_read_ends_no_warming() {
    for unread in 0..3 {
        let rig = rig_with(KeepWarm::ToolWaits).await;
        rig.sessions.running.store(true, Ordering::SeqCst);
        rig.provider.replies.lock().unwrap().push_back(answer(10));
        *rig.sessions.unread.lock().unwrap() = Some(unread);
        rig.fire().await;
        assert!(rig.provider.received.lock().unwrap().is_empty());
        assert_eq!(rig.clock_of().expect("still armed").retries, 1, "{unread}");
        *rig.sessions.unread.lock().unwrap() = None;
        rig.fire().await;
        assert_eq!(rig.clock_of().expect("still armed").warms, 1, "{unread}");
    }
}

/// The provider got a warm and closed the connection. It may have worked on it, so a row says
/// that a warm went out and that nobody knows what it cost.
#[tokio::test]
async fn a_warm_that_the_provider_never_answered_is_billed_with_unknown_counts() {
    let rig = rig_with(KeepWarm::Auto).await;
    rig.provider.closes.store(true, Ordering::SeqCst);
    rig.fire().await;
    tokio::task::yield_now().await;
    let billed = rig.sessions.billed.lock().unwrap().clone();
    assert_eq!(billed.len(), 1, "{billed:?}");
    assert_eq!(billed[0]["request_kind"], "keep_warm", "{billed:?}");
    assert_eq!(billed[0]["usage"], json!({}), "{billed:?}");
    assert!(billed[0].get("status").is_none(), "{billed:?}");
}

/// After a restore the start waits until every saved state is gone, so that none of them warms
/// a cache for a request that the restored chat doesn't have.
#[test]
fn a_saved_state_that_cannot_be_deleted_is_an_error() {
    let root = tempfile::tempdir().unwrap();
    forget_saved_warming(root.path(), &Default::default()).unwrap();
    let session = root.path().join("claude-code/sessions").join(SESSION);
    let file = session.join(record::FILE);
    // A folder in the file's place can't be deleted as a file.
    std::fs::create_dir_all(&file).unwrap();
    assert!(forget_saved_warming(root.path(), &Default::default()).is_err());
    std::fs::remove_dir(&file).unwrap();
    std::fs::write(&file, "{}").unwrap();
    forget_saved_warming(root.path(), &Default::default()).unwrap();
    assert!(!file.exists());
}

/// A rig whose session is armed and due, its clock at its due time.
async fn rig_with(mode: KeepWarm) -> Rig {
    let rig = rig(mode).await;
    rig.warmer.real(SESSION, request(), &read_cache());
    let due = rig.clock_of().unwrap().due();
    rig.clock.store(due, Ordering::SeqCst);
    rig
}

#[tokio::test]
async fn warming_stops_for_the_session_its_cache_and_its_account() {
    // The session ended.
    let rig = rig_with(KeepWarm::Auto).await;
    rig.set_clock(Clock {
        warms: 1,
        ..rig.clock_of().unwrap()
    });
    rig.sessions.ended.store(true, Ordering::SeqCst);
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("session-ended")]);

    // The cache was gone: the warm read nothing.
    let rig = rig_with(KeepWarm::Auto).await;
    rig.set_clock(Clock {
        warms: 1,
        ..rig.clock_of().unwrap()
    });
    rig.provider.replies.lock().unwrap().push_back(answer(0));
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("unsupported")]);

    // Too close to expiry for a warm to land in time.
    let rig = rig_with(KeepWarm::Auto).await;
    let armed = rig.clock_of().unwrap();
    rig.set_clock(Clock {
        warms: 1,
        ..armed.clone()
    });
    rig.clock
        .store(armed.expires_at_ms - MARGIN_MS, Ordering::SeqCst);
    rig.fire().await;
    assert_eq!(rig.reasons(), [json!("deadline-missed")]);

    // The caller stopped asking: no report, its caller knows.
    let rig = rig_with(KeepWarm::Auto).await;
    rig.set_clock(Clock {
        warms: 1,
        ..rig.clock_of().unwrap()
    });
    *rig.sessions.policy.lock().unwrap() = None;
    rig.fire().await;
    assert!(rig.reasons().is_empty());
    assert!(rig.clock_of().is_none());
}

#[tokio::test]
async fn a_refused_warm_tries_again_on_its_schedule_and_a_real_request_resets_the_count() {
    let rig = rig_with(KeepWarm::Auto).await;
    rig.provider.replies.lock().unwrap().push_back(Reply {
        status: 529,
        headers: vec![("content-type", "application/json".into())],
        body: br#"{"type":"error","error":{"type":"overloaded_error","message":"busy"}}"#.to_vec(),
    });
    rig.fire().await;
    let retrying = rig.clock_of().unwrap();
    assert_eq!(retrying.retries, 1);
    assert_eq!(retrying.warms, 0);
    tokio::task::yield_now().await;
    assert_eq!(rig.sessions.billed.lock().unwrap()[0]["outcome"], "failed");

    rig.set_clock(Clock {
        warms: 7,
        ..retrying
    });
    rig.warmer.real(SESSION, request(), &read_cache());
    let reset = rig.clock_of().unwrap();
    assert_eq!((reset.warms, reset.retries), (0, 0));
}

#[tokio::test]
async fn a_start_resumes_the_warming_a_session_saved() {
    let rig = rig(KeepWarm::Auto).await;
    rig.warmer.real(SESSION, request(), &read_cache());
    let saved = rig.clock_of().unwrap();
    let dir = rig.folder.path().join(SESSION);
    // The first save writes at once; wait for it.
    for _ in 0..100 {
        if dir.join(record::FILE).exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (session_ref, request, clock) = record::load(&dir.join(record::FILE)).unwrap();
    assert_eq!(session_ref, SESSION);
    assert_eq!(clock, saved);
    assert_eq!(request.body.whole(), BODY.as_bytes());

    // Another session's folder can't be searched. That costs only its own warming.
    #[cfg(unix)]
    let closed = {
        use std::os::unix::fs::PermissionsExt;
        let closed = rig.folder.path().join("closed");
        std::fs::create_dir(&closed).unwrap();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        closed
    };

    let started = Warmer::with_clock(
        rig.sessions.clone(),
        Arc::new(Vault::new(Arc::new(FakeVault::new()))),
        Arc::new(
            forward::Sender::new(forward::Upstream::plain_http(&rig.provider.authority).unwrap())
                .unwrap(),
        ),
        Arc::default(),
        Box::new(|| START_MS + 60_000),
    );
    started.clone().restore().await;
    assert_eq!(
        started.targets.lock().unwrap()[SESSION].clock,
        saved,
        "the counts carry over"
    );
    #[cfg(unix)]
    std::fs::set_permissions(&closed, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();

    // Whether the session is still there can't be told at the start: its first warm asks again.
    let unsure = Warmer::with_clock(
        rig.sessions.clone(),
        Arc::new(Vault::new(Arc::new(FakeVault::new()))),
        Arc::new(
            forward::Sender::new(forward::Upstream::plain_http(&rig.provider.authority).unwrap())
                .unwrap(),
        ),
        Arc::default(),
        Box::new(|| START_MS + 60_000),
    );
    *rig.sessions.unread.lock().unwrap() = Some(0);
    unsure.clone().restore().await;
    *rig.sessions.unread.lock().unwrap() = None;
    assert!(unsure.targets.lock().unwrap().contains_key(SESSION));
    assert!(dir.join(record::FILE).exists());

    // An expired record is dropped and its file deleted.
    let late = Warmer::with_clock(
        rig.sessions.clone(),
        Arc::new(Vault::new(Arc::new(FakeVault::new()))),
        Arc::new(
            forward::Sender::new(forward::Upstream::plain_http(&rig.provider.authority).unwrap())
                .unwrap(),
        ),
        Arc::default(),
        Box::new(|| START_MS + LONG_MS),
    );
    late.clone().restore().await;
    assert!(late.targets.lock().unwrap().is_empty());
    for _ in 0..100 {
        if !dir.join(record::FILE).exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!dir.join(record::FILE).exists());
}

#[cfg(unix)]
#[test]
fn a_saved_state_others_can_read_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let folder = tempfile::tempdir().unwrap();
    record::save(
        folder.path(),
        SESSION,
        &request(),
        &Clock {
            ttl_ms: LONG_MS,
            expires_at_ms: START_MS + LONG_MS,
            warms: 0,
            retries: 0,
            cached_tokens: None,
        },
    )
    .unwrap();
    let file = folder.path().join(record::FILE);
    assert!(record::load(&file).is_ok());
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(record::load(&file).is_err());
}

/// A warm resends a request of the session, so it goes out only in the trust period that
/// request's run was in, also for a warming a restart resumed from its saved state.
#[tokio::test]
async fn a_warm_from_another_trust_period_is_not_sent() {
    let rig = rig(KeepWarm::Auto).await;
    let request = Arc::try_unwrap(request())
        .ok()
        .unwrap()
        .with_catalog(Held::Data(Some("before".into())));
    rig.warmer.real(SESSION, Arc::new(request), &read_cache());
    let armed = rig.clock_of().unwrap();
    let dir = rig.folder.path().join(SESSION);
    let kept = rig.warmer.targets.lock().unwrap()[SESSION].request.clone();
    record::save(&dir, SESSION, &kept, &armed).unwrap();
    let (_, saved, _) = record::load(&dir.join(record::FILE)).unwrap();
    assert_eq!(saved.catalog, Held::Data(Some("before".into())));

    rig.clock.store(armed.due(), Ordering::SeqCst);
    *rig.sessions.catalog.lock().unwrap() = Some("after".into());
    rig.fire().await;
    assert!(rig.provider.received.lock().unwrap().is_empty());
    assert!(rig.sessions.billed.lock().unwrap().is_empty());
    assert!(rig.clock_of().is_none(), "the warming goes on");
}
