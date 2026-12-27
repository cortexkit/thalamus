//! An input whose answer is lost in the holder, driven through the module's own delivery
//! path against a real holder and a stand-in OpenCode 2 server.

use super::super::{held, Attached, Config, Opencode2Host};
use crate::runner::host::Host;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thalamus_harness::contract::{DeliveryClass, DeliveryId, DeliveryOrigin, SessionId};
use thalamus_harness::ledger::{DeliveryCaller, DeliveryRequest, ReceiptState};

/// Names the stand-in server's markers folder; set only in the stand-in's environment.
const STANDIN: &str = "THALAMUS_TEST_OPENCODE2_STANDIN";
const PASSWORD: &str = "THALAMUS_TEST_OPENCODE2_PASSWORD";
const SESSION: &str = "ses_unresolved";

#[path = "tests/not_forwarded.rs"]
mod not_forwarded_tests;

/// A stand-in for the shared OpenCode 2 server, when this test binary runs with
/// [`STANDIN`] naming its markers folder; run in the test runner itself it does nothing.
/// It announces its listener on stdout as OpenCode does, and serves:
/// - `POST /api/session/<id>/prompt`: stores the message the body names and appends its
///   text to `prompts`. A prompt whose text is `lose` is stored and its connection closed
///   with no answer, as a server that took a prompt and then lost its connection does. So
///   is the next prompt of any text while the file `lose-next` exists, which it removes.
/// - `GET /api/session/<id>/inbox`: always empty.
/// - `GET /api/session/<id>/message/<mid>`: the stored message, or 404; `500` while the
///   file `reads-fail` exists, as a server that can't answer reads just then; 404 while the
///   file `absent` exists, as a server that holds a prompt it hasn't stored yet.
#[test]
fn standin_opencode2_server() {
    let Ok(markers) = std::env::var(STANDIN) else {
        return;
    };
    let markers = PathBuf::from(markers);
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    {
        let mut out = std::io::stdout().lock();
        writeln!(
            out,
            "stand-in server listening on http://{}",
            listener.local_addr().unwrap()
        )
        .unwrap();
        out.flush().unwrap();
    }
    if markers.join("unreachable").exists() {
        drop(listener);
        loop {
            std::thread::park();
        }
    }
    let stored = Arc::new(Mutex::new(BTreeMap::<String, Value>::new()));
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let (markers, stored) = (markers.clone(), stored.clone());
        std::thread::spawn(move || serve(stream, &markers, &stored));
    }
}

fn serve(mut stream: std::net::TcpStream, markers: &Path, stored: &Mutex<BTreeMap<String, Value>>) {
    let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    if reader.read_line(&mut line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let mut length = 0usize;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).unwrap_or(0) == 0 {
            return;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap_or(0);
            }
        }
    }
    let mut body = vec![0u8; length];
    if reader.read_exact(&mut body).is_err() {
        return;
    }
    let respond = |stream: &mut std::net::TcpStream, status: u16, body: Value| {
        let body = body.to_string();
        let _ = write!(
            stream,
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
    };
    let route: Vec<&str> = target.split('/').collect();
    match (method.as_str(), route.as_slice()) {
        ("POST", ["", "api", "session", _, "prompt"]) => {
            let request: Value = serde_json::from_slice(&body).unwrap_or_default();
            let text = request["text"].as_str().unwrap_or_default().to_owned();
            let mut prompts = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(markers.join("prompts"))
                .unwrap();
            writeln!(prompts, "{text}").unwrap();
            // The state the ledger held for this prompt's delivery as the server took it,
            // read from the module's store, for a test of the order of the two.
            if text == "check the ledger" {
                let delivery = request["metadata"]
                    [crate::runner::store::entry_codec::opencode2::DELIVERY_KEY]["delivery_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let state: Option<String> =
                    rusqlite::Connection::open(markers.join("..").join("store.db"))
                        .and_then(|store| {
                            store.query_row(
                                "SELECT state FROM harness_delivery WHERE id = ?1",
                                [&delivery],
                                |row| row.get(0),
                            )
                        })
                        .ok();
                std::fs::write(
                    markers.join("ledger-at-prompt"),
                    state.unwrap_or_else(|| "none".into()),
                )
                .unwrap();
            }
            let id = request["id"].as_str().unwrap_or_default().to_owned();
            let message = json!({"id": id, "type": "user", "metadata": request["metadata"]});
            stored.lock().unwrap().insert(id, message);
            if text == "lose" || std::fs::remove_file(markers.join("lose-next")).is_ok() {
                let _ = stream.shutdown(std::net::Shutdown::Both);
                return;
            }
            respond(&mut stream, 200, json!({"data": {}}));
        }
        ("GET", ["", "api", "session", _, "inbox"]) => {
            respond(&mut stream, 200, json!({"data": []}));
        }
        ("GET", ["", "api", "session", _, "message", mid]) => {
            if markers.join("reads-fail").exists() {
                return respond(&mut stream, 500, json!({"error": "busy"}));
            }
            if markers.join("absent").exists() {
                return respond(&mut stream, 404, json!({"error": "not found"}));
            }
            match stored.lock().unwrap().get(*mid) {
                Some(message) => respond(&mut stream, 200, json!({"data": message})),
                None => respond(&mut stream, 404, json!({"error": "not found"})),
            }
        }
        _ => respond(&mut stream, 404, json!({"error": "no route"})),
    }
}

/// Starts [`standin_opencode2_server`] under the holder `host_id`.
pub(in crate::opencode2) fn standin_spec(
    host_id: &str,
    markers: &Path,
) -> thalamus_holder::LaunchSpec {
    #[cfg(windows)]
    let search_path = (
        "SystemRoot".to_owned(),
        std::env::var("SystemRoot").unwrap(),
    );
    #[cfg(unix)]
    let search_path = ("PATH".to_owned(), "/usr/bin:/bin".to_owned());
    thalamus_holder::LaunchSpec {
        host_id: host_id.into(),
        kind: "test".into(),
        program: std::env::current_exe().unwrap(),
        args: [
            "--exact",
            "opencode2::unresolved::tests::standin_opencode2_server",
            "--nocapture",
        ]
        .map(String::from)
        .to_vec(),
        env: [
            search_path,
            (STANDIN.to_owned(), markers.display().to_string()),
        ]
        .into(),
        env_clear: true,
        control: Some(thalamus_holder::host_calls::ControlSpec {
            username: "opencode".into(),
            password_variable: PASSWORD.into(),
            events_path: None,
        }),
        ..Default::default()
    }
}

fn delivery(id: &str, text: &str) -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: SessionId(SESSION.into()),
        class: DeliveryClass::Queue,
        origin: DeliveryOrigin::Person,
        text: text.into(),
        text_sha256: None,
        template: None,
        caller: DeliveryCaller::Core,
        hold_limit: None,
        model: None,
    }
}

/// A host attached at generation 1 to a real holder of a stand-in server
/// ([`standin_opencode2_server`]), hosting session [`SESSION`] as `head`.
struct Rig {
    _dir: tempfile::TempDir,
    markers: PathBuf,
    ledger: crate::management::SharedLedger,
    host: Arc<Opencode2Host>,
    record: thalamus_holder::record::HolderRecord,
}

impl Rig {
    async fn new() -> Self {
        Self::with_unreachable_server(false).await
    }

    async fn with_unreachable_server(unreachable: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let markers = root.join("markers");
        std::fs::create_dir_all(&markers).unwrap();
        if unreachable {
            std::fs::write(markers.join("unreachable"), "").unwrap();
        }
        let (_, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger.clone(),
            Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                loader: None,
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        ));
        let _ = host.this.set(Arc::downgrade(&host));

        let spec = standin_spec(held::HOST_ID, &markers);
        let mut launched = host
            .secrets()
            .unwrap()
            .launch(&root, &crate::holder_launch::image().unwrap(), &spec)
            .await
            .expect("the holder launched");
        std::thread::spawn(move || {
            let _ = launched.child.wait();
        });
        let record = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(Some(record)) = thalamus_holder::record::read_record(&host.record_path())
                {
                    if record.host.is_some() {
                        return record;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the holder recorded its server");
        let (events, _events) = tokio::sync::mpsc::unbounded_channel();
        let attached = held::Held::attach(
            &host.secrets().unwrap(),
            &record,
            1,
            Duration::from_secs(10),
            events,
            None,
            &crate::holder_launch::compat::Compat::this_build(),
        )
        .await
        .expect("attached to the holder");
        {
            let mut server = host.server.lock().await;
            host.attached(&mut server, attached);
        }
        host.attached.lock().unwrap().insert(
            "head".into(),
            Attached {
                session: SessionId(SESSION.into()),
                reference: "head-ref".into(),
                directory: root.display().to_string(),
            },
        );
        Self {
            _dir: dir,
            markers,
            ledger,
            host,
            record,
        }
    }

    fn state(&self, id: &str) -> ReceiptState {
        self.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .state
    }

    /// The prompts the stand-in server took, by text, in order.
    fn prompts(&self) -> Vec<String> {
        std::fs::read_to_string(self.markers.join("prompts"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// Post a prompt whose answer the holder loses; its delivery is `outcome_unknown`.
    async fn lose_one(&self) {
        let lost = self
            .host
            .deliver("head", delivery("lost", "lose"))
            .await
            .unwrap();
        assert_eq!(lost.state, ReceiptState::OutcomeUnknown);
    }

    /// Move the clock the wait is measured by ahead by `by`.
    fn advance(&self, by: Duration) {
        *self.host.unresolved.clock_ahead.lock().unwrap() += by;
    }

    async fn reattach(&self, generation: u64) {
        {
            let mut server = self.host.server.lock().await;
            self.host.stop_server(&mut server);
        }
        let (events, _events) = tokio::sync::mpsc::unbounded_channel();
        let attached = held::Held::attach(
            &self.host.secrets().unwrap(),
            &self.record,
            generation,
            Duration::from_secs(10),
            events,
            None,
            &crate::holder_launch::compat::Compat::this_build(),
        )
        .await
        .unwrap();
        let mut server = self.host.server.lock().await;
        self.host.attached(&mut server, attached);
    }
}

/// The ledger records a delivery as handed over before its prompt is posted to the
/// server: the server, reading the module's store as it takes the prompt, finds the
/// delivery's receipt already `handed_to_host`; and a delivery refused before it is
/// recorded (for a session the host doesn't hold) leaves no receipt and posts nothing.
/// The runner relies on this order: a hand-over refused with no receipt provably left
/// nothing outside the module, so it may hand the prompt over again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_ledger_records_a_delivery_before_its_prompt_is_posted() {
    let rig = Rig::new().await;
    let refused = rig
        .host
        .deliver("no-such-key", delivery("refused", "refused prompt"))
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert!(rig
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId("refused".into()))
        .unwrap()
        .is_none());
    assert!(rig.prompts().is_empty(), "{:?}", rig.prompts());
    rig.host
        .deliver("head", delivery("checked", "check the ledger"))
        .await
        .unwrap();
    assert_eq!(rig.prompts(), ["check the ledger"]);
    assert_eq!(
        std::fs::read_to_string(rig.markers.join("ledger-at-prompt")).unwrap(),
        "handed_to_host"
    );
}

/// A prompt whose answer is lost in the holder leaves its op `unknown`, and the holder
/// refuses the session's next input behind it: that delivery is not sent, never
/// `outcome_unknown`. A later attachment, as after a module restart, takes the op up from
/// the holder's handover. Once the server can be read, the module reads the lost prompt's
/// message and resolves the op, the lost delivery lands from what the server stores, and
/// the session's next input goes through. The lost prompt is never sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_input_is_resolved_from_the_server_and_the_sessions_inputs_go_on() {
    let rig = Rig::new().await;
    let (markers, ledger, host, record) = (&rig.markers, &rig.ledger, &rig.host, &rig.record);
    let state = |id: &str| {
        ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .state
    };
    let prompts = || {
        std::fs::read_to_string(markers.join("prompts"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };

    // The server can't be read yet, so nothing resolves the lost prompt for now.
    std::fs::write(markers.join("reads-fail"), "").unwrap();
    let lost = host
        .deliver("head", delivery("lost", "lose"))
        .await
        .unwrap();
    assert_eq!(lost.state, ReceiptState::OutcomeUnknown);
    let refused = host
        .deliver("head", delivery("refused", "behind"))
        .await
        .unwrap();
    assert!(
        matches!(refused.state, ReceiptState::NotSent { .. }),
        "an input the holder refused behind an unknown one: {:?}",
        refused.state
    );
    assert_eq!(prompts(), ["lose"], "the refused input reached the server");
    assert!(host.has_unresolved());

    // As after a module restart: a new attachment knows nothing of the lost prompt but
    // what the holder hands over.
    {
        let mut server = host.server.lock().await;
        host.stop_server(&mut server);
    }
    host.unresolved.ops.lock().unwrap().clear();
    let (events, _events) = tokio::sync::mpsc::unbounded_channel();
    let attached = held::Held::attach(
        &host.secrets().unwrap(),
        record,
        2,
        Duration::from_secs(10),
        events,
        None,
        &crate::holder_launch::compat::Compat::this_build(),
    )
    .await
    .expect("attached to the holder again");
    {
        let mut server = host.server.lock().await;
        host.attached(&mut server, attached);
    }
    assert!(
        host.has_unresolved(),
        "the holder's handover of the unknown prompt wasn't taken up"
    );

    // The server answers reads again: the lost prompt's message is found, its op is
    // resolved, and its delivery lands.
    std::fs::remove_file(markers.join("reads-fail")).unwrap();
    host.settle_unresolved().await;
    assert!(
        !host.has_unresolved(),
        "the lost prompt's op wasn't resolved"
    );
    assert!(
        matches!(state("lost"), ReceiptState::Landed { .. }),
        "{:?}",
        state("lost")
    );

    let next = host
        .deliver("head", delivery("next", "after"))
        .await
        .unwrap();
    assert_eq!(next.state, ReceiptState::HandedToHost);
    assert_eq!(
        prompts(),
        ["lose", "after"],
        "the lost prompt was sent again, or the next one wasn't sent"
    );
    assert!(matches!(state("refused"), ReceiptState::NotSent { .. }));
    host.shutdown().await;
}

/// A lost prompt the server holds but hasn't stored yet reads as not found once. That is
/// no proof it won't land: its op stays unresolved and the session's next input is still
/// refused. Once its message is stored the op resolves as landed, and only then does the
/// next input go through, so it reaches the server after the lost prompt's message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_not_found_once_keeps_its_input_unresolved_until_it_is_found() {
    let rig = Rig::new().await;
    std::fs::write(rig.markers.join("absent"), "").unwrap();
    rig.lose_one().await;
    rig.host.settle_unresolved().await;
    assert!(
        rig.host.has_unresolved(),
        "an input whose message was not found once was resolved"
    );
    let refused = rig
        .host
        .deliver("head", delivery("refused", "behind"))
        .await
        .unwrap();
    assert!(
        matches!(refused.state, ReceiptState::NotSent { .. }),
        "{:?}",
        refused.state
    );
    std::fs::remove_file(rig.markers.join("absent")).unwrap();
    rig.host.settle_unresolved().await;
    assert!(!rig.host.has_unresolved());
    assert!(
        matches!(rig.state("lost"), ReceiptState::Landed { .. }),
        "{:?}",
        rig.state("lost")
    );
    let next = rig
        .host
        .deliver("head", delivery("next", "after"))
        .await
        .unwrap();
    assert_eq!(next.state, ReceiptState::HandedToHost);
    assert_eq!(rig.prompts(), ["lose", "after"]);
    rig.host.shutdown().await;
}

/// A lost prompt whose message every read for the whole wait finds absent is resolved as
/// not landed once the wait is over, and the session's next input goes through. Its
/// delivery keeps its unknown outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_absent_for_the_whole_wait_resolves_its_input_as_not_landed() {
    let rig = Rig::new().await;
    std::fs::write(rig.markers.join("absent"), "").unwrap();
    rig.lose_one().await;
    rig.host.settle_unresolved().await;
    rig.advance(super::NOT_LANDED_AFTER - Duration::from_secs(1));
    rig.host.settle_unresolved().await;
    assert!(
        rig.host.has_unresolved(),
        "resolved before the wait was over"
    );
    rig.advance(Duration::from_secs(1));
    rig.host.settle_unresolved().await;
    assert!(
        !rig.host.has_unresolved(),
        "not resolved after the whole wait"
    );
    assert_eq!(rig.state("lost"), ReceiptState::OutcomeUnknown);
    let next = rig
        .host
        .deliver("head", delivery("next", "after"))
        .await
        .unwrap();
    assert_eq!(next.state, ReceiptState::HandedToHost);
    assert_eq!(rig.prompts(), ["lose", "after"]);
    rig.host.shutdown().await;
}

/// A read that fails after the message was first found absent neither resolves the op,
/// even past the wait, nor restarts the wait: the next read that finds the message
/// absent resolves it at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_read_neither_resolves_an_input_nor_restarts_its_wait() {
    let rig = Rig::new().await;
    std::fs::write(rig.markers.join("absent"), "").unwrap();
    rig.lose_one().await;
    rig.host.settle_unresolved().await;
    rig.advance(super::NOT_LANDED_AFTER + Duration::from_secs(1));
    std::fs::write(rig.markers.join("reads-fail"), "").unwrap();
    rig.host.settle_unresolved().await;
    assert!(
        rig.host.has_unresolved(),
        "a failed read resolved the input"
    );
    std::fs::remove_file(rig.markers.join("reads-fail")).unwrap();
    rig.host.settle_unresolved().await;
    assert!(
        !rig.host.has_unresolved(),
        "a failed read restarted the input's wait"
    );
    rig.host.shutdown().await;
}

/// The answer to the prompt that resumes a cut turn is lost, as when the project folder
/// took longer to open than the holder waits. The prompt names no delivery, but its outcome
/// is read from the server all the same: the holder refuses every later input of the
/// session until then, the prompt's next post included. A message sent meanwhile is held
/// back under the prompt's own id, and goes on once that outcome is known.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_resume_prompt_is_resolved_and_releases_what_waits_behind_it() {
    let rig = Rig::new().await;
    let session = SessionId(SESSION.into());
    std::fs::write(rig.markers.join("absent"), "").unwrap();
    std::fs::write(rig.markers.join("lose-next"), "").unwrap();
    assert!(!rig.host.resume_cut_turn(&session, "msg_resume").await);
    assert!(rig.host.has_unresolved(), "nobody asks for its outcome");
    let blocked = rig
        .host
        .deliver("head", delivery("behind", "a message sent meanwhile"))
        .await
        .unwrap();
    let proof = blocked.not_forwarded.as_ref().expect("held back");
    assert_eq!(
        proof.cause,
        thalamus_harness::ledger::not_forwarded_causes::BLOCKED
    );
    assert_eq!(proof.blocked_by, Some(DeliveryId("msg_resume".into())));

    rig.host.settle_unresolved().await;
    rig.advance(super::NOT_LANDED_AFTER + Duration::from_secs(1));
    rig.host.settle_unresolved().await;
    assert!(!rig.host.has_unresolved());
    let released = rig
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId("behind".into()))
        .unwrap()
        .unwrap();
    assert!(released.blocker_resolved);
    // The first repeat waits a second.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(rig.host.resume_cut_turn(&session, "msg_resume").await);
    let resume = super::super::RESTART_PROMPT;
    assert_eq!(rig.prompts().len(), 2 * resume.lines().count());
    rig.host.shutdown().await;
}

/// The answer to a resume prompt is lost while the server is still opening the folder. The
/// person stops the run before the server has stored the prompt, so there is nothing to take
/// back yet. When the prompt lands after all, the turn that it starts is ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_prompt_that_lands_after_the_stop_starts_no_turn() {
    use crate::runner::stand_in;
    let rig = Rig::new().await;
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let first = json!({"prompt":"hello", "send_id":"first"});
    let sent = f.call(&owner, "session.send", first).await.unwrap();
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    let stop = json!({"run_id": sent["run_id"]});
    f.call(&owner, "run.cancel", stop).await.unwrap();
    f.observe(&reference).await;
    let interrupts = || f.host.session(|session| session.interrupts);
    let before = interrupts();

    let session = SessionId(SESSION.into());
    for marker in ["absent", "lose-next"] {
        std::fs::write(rig.markers.join(marker), "").unwrap();
    }
    assert!(!rig.host.resume_cut_turn(&session, "msg_resume").await);
    // The lost answer started a pass of its own. Beside the passes below it would end the turn
    // a second time on a slow computer.
    while rig
        .host
        .unresolved
        .settling
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The stand-in of the runner knows no run that waits for this prompt.
    rig.host.attached.lock().unwrap().insert(
        "head".into(),
        Attached {
            session: session.clone(),
            reference: reference.clone(),
            directory: rig.markers.display().to_string(),
        },
    );
    rig.host.runner.set(Arc::downgrade(&f.runner)).ok().unwrap();
    rig.host.settle_unresolved().await;
    assert_eq!(interrupts(), before, "nothing has landed yet");
    assert!(rig.host.has_unresolved());

    std::fs::remove_file(rig.markers.join("absent")).unwrap();
    rig.host.settle_unresolved().await;
    assert_eq!(interrupts(), before + 1);
    assert!(!rig.host.has_unresolved());
    // A chat that isn't hosted any more gets no prompt either.
    rig.host.attached.lock().unwrap().remove("head");
    std::fs::write(rig.markers.join("absent"), "").unwrap();
    let prompts = rig.prompts().len();
    assert!(!rig.host.resume_cut_turn(&session, "msg_again").await);
    assert_eq!(rig.prompts().len(), prompts);
    rig.host.shutdown().await;
}
