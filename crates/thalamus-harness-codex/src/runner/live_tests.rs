//! The runner against a real codex-cli 0.144.0 app-server on the sealed `crate::host::Host`, with
//! a loopback fake Responses provider as the only model, so no credentials or quota are used
//! and the operator's Codex home is never read. Ignored in CI, which has no Codex: run it by
//! hand with `THALAMUS_CODEX_BIN` naming the pinned executable. It fails when that is unset
//! rather than passing without Codex.
#![cfg(target_os = "linux")]
use super::tests::{facts, host, open_ledger, record_changes, Recheck, TestClock};
use super::*;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Instant;

/// A loopback Responses endpoint on an ephemeral port that answers every model request
/// with one fixed reply, optionally holding requests until the test releases them.
struct Provider {
    url: String,
    stop: Arc<AtomicBool>,
    hold: Arc<AtomicBool>,
    /// While holding, requests numbered at or below this are answered anyway.
    released: Arc<AtomicUsize>,
    arrived: Arc<AtomicUsize>,
    bodies: Arc<Mutex<Vec<Value>>>,
    thread: Option<JoinHandle<()>>,
}
impl Provider {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!(
            "http://127.0.0.1:{}/v1",
            listener.local_addr().unwrap().port()
        );
        let stop = Arc::new(AtomicBool::new(false));
        let hold = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicUsize::new(0));
        let arrived = Arc::new(AtomicUsize::new(0));
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let (s, h, a, b) = (stop.clone(), hold.clone(), arrived.clone(), bodies.clone());
        let r = released.clone();
        let worker = thread::spawn(move || {
            let mut workers = Vec::new();
            while !s.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let (s, h, a, b) = (s.clone(), h.clone(), a.clone(), b.clone());
                        let r = r.clone();
                        workers.push(thread::spawn(move || serve(stream, &s, &h, &r, &a, &b)));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    Err(e) => panic!("fake provider accept: {e}"),
                }
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        Self {
            url,
            stop,
            hold,
            released,
            arrived,
            bodies,
            thread: Some(worker),
        }
    }
    fn hold_next(&self) -> usize {
        let arrived = self.arrived.load(Ordering::SeqCst);
        self.released.store(arrived, Ordering::SeqCst);
        self.hold.store(true, Ordering::SeqCst);
        arrived
    }
    /// Answer the requests that arrived so far and keep holding later ones.
    fn release_arrived(&self) -> usize {
        let arrived = self.arrived.load(Ordering::SeqCst);
        self.released.store(arrived, Ordering::SeqCst);
        arrived
    }
    fn release(&self) {
        self.hold.store(false, Ordering::SeqCst);
    }
    fn wait_arrival(&self, previous: usize) {
        assert!(self.arrived_after(previous), "model request did not arrive");
    }
    fn arrived_after(&self, previous: usize) -> bool {
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.arrived.load(Ordering::SeqCst) <= previous && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        self.arrived.load(Ordering::SeqCst) > previous
    }
    fn saw(&self, text: &str) -> bool {
        lock(&self.bodies)
            .iter()
            .any(|body| body.to_string().contains(text))
    }
}
impl Drop for Provider {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.hold.store(false, Ordering::SeqCst);
        if let Some(worker) = self.thread.take() {
            let _ = worker.join();
        }
    }
}
fn serve(
    stream: TcpStream,
    stop: &AtomicBool,
    hold: &AtomicBool,
    released: &AtomicUsize,
    arrived: &AtomicUsize,
    bodies: &Mutex<Vec<Value>>,
) {
    // On macOS an accepted socket inherits the listener's non-blocking mode, so a read
    // before the request bytes arrive would fail with WouldBlock and drop the request.
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut length = 0;
    let mut first = String::new();
    // A killed or interrupted client may drop its connection at any point.
    if reader.read_line(&mut first).is_err() {
        return;
    }
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() {
            return;
        }
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some((key, value)) = line.split_once(':') {
            if key.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse::<usize>().unwrap();
            }
        }
    }
    assert!(length <= 8 * 1024 * 1024);
    let mut body = vec![0; length];
    if reader.read_exact(&mut body).is_err() {
        return;
    }
    if first.starts_with("GET ") {
        let _ = reader.get_mut().write_all(
            b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"data\":[]}",
        );
        return;
    }
    lock(bodies).push(serde_json::from_slice(&body).unwrap());
    let n = arrived.fetch_add(1, Ordering::SeqCst) + 1;
    while hold.load(Ordering::SeqCst)
        && n > released.load(Ordering::SeqCst)
        && !stop.load(Ordering::SeqCst)
    {
        thread::sleep(Duration::from_millis(5));
    }
    let item = json!({"type":"message","id":format!("msg_{n}"),"role":"assistant","phase":"final_answer","status":"completed","content":[{"type":"output_text","text":"offline-ok"}]});
    let events = [
        json!({"type":"response.created","response":{"id":format!("resp_{n}")}}),
        json!({"type":"response.output_item.added","output_index":0,"item":item}),
        json!({"type":"response.output_text.delta","item_id":format!("msg_{n}"),"output_index":0,"content_index":0,"delta":"offline-ok"}),
        json!({"type":"response.output_item.done","output_index":0,"item":item}),
        json!({"type":"response.completed","response":{"id":format!("resp_{n}"),"status":"completed","output":[item],"usage":{"input_tokens":40,"output_tokens":8,"total_tokens":48}}}),
    ];
    let payload: String = events
        .iter()
        .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
        .collect();
    let response = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len());
    // An interrupt closes a held connection before its response arrives.
    let _ = reader.get_mut().write_all(response.as_bytes());
}

#[test]
#[ignore = "requires THALAMUS_CODEX_BIN pointing at installed codex-cli 0.144.0; private fake Responses provider only"]
fn real_codex_runner_send_steer_queue_and_interrupt() {
    let binary = std::env::var_os("THALAMUS_CODEX_BIN")
        .expect("set THALAMUS_CODEX_BIN to the pinned installed Codex executable");
    let provider = Provider::start();
    // The session's module-tool front, which Codex must reach at startup.
    let front = Arc::new(crate::mcp::tests::LiveFront::start());
    // Scratch lives under TMPDIR rather than a fixed /tmp path, which a sandboxed shell
    // may not be allowed to write; the root's ancestors are audited like any root.
    let temp = tempfile::tempdir().unwrap();
    let (_store, ledger) = open_ledger(&temp.path().join("ledger.sqlite"));
    let changes = record_changes(&ledger);
    // The provider stands in for the gateway's `/codex/` route; it answers any path.
    let gateway_port = provider
        .url
        .trim_start_matches("http://127.0.0.1:")
        .trim_end_matches("/v1")
        .parse()
        .unwrap();
    let launcher = Arc::new(HostLauncher::new(
        binary.into(),
        temp.path().to_path_buf(),
        gateway_port,
        Duration::from_secs(20),
        front.clone(),
        crate::gateway::tests::RecordingRegistry::new(temp.path().join("gateway-events.log")),
    ));
    let runner = Runner::new(
        ledger.clone(),
        Arc::new(Recheck::default()),
        Arc::new(TestClock(AtomicU64::new(100))),
        launcher.clone(),
        facts(),
        RunnerOptions {
            rpc_timeout: Duration::from_secs(20),
            turn_event_timeout: Duration::from_secs(20),
        },
    );
    let handle = runner.attach(&host(), LaunchMode::Start).unwrap();
    let request = |id: &str, class, text: &str| DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: handle.id.clone(),
        class,
        origin: DeliveryOrigin::Person,
        text: text.into(),
        caller: DeliveryCaller::Core,
        hold_limit: None,
    };
    let state = |id: &str| {
        lock(&ledger)
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .state
    };
    let landed = |id: &str| matches!(state(id), ReceiptState::Landed { .. });

    // An idle send starts a turn and lands on its user item's client id.
    let first = runner
        .submit(
            &handle,
            request("a", DeliveryClass::Steer, "FIRST_SYNTHETIC_USER"),
        )
        .unwrap();
    assert_eq!(first.state, ReceiptState::HandedToHost);
    runner.pump(&handle).unwrap();
    assert!(landed("a"), "first send did not land: {:?}", state("a"));

    // While a model request is held: a queue delivery is kept by the runner (receipt
    // `accepted`), and a steer is sent with `expectedTurnId` set to the running turn.
    let previous = provider.hold_next();
    runner
        .submit(
            &handle,
            request("b", DeliveryClass::Steer, "HELD_SYNTHETIC_USER"),
        )
        .unwrap();
    provider.wait_arrival(previous);
    let queued = runner
        .submit(
            &handle,
            request("q", DeliveryClass::Queue, "QUEUED_SYNTHETIC_USER"),
        )
        .unwrap();
    assert_eq!(queued.state, ReceiptState::Accepted);
    let steer = runner
        .submit(
            &handle,
            request("s", DeliveryClass::Steer, "STEER_SYNTHETIC_USER"),
        )
        .unwrap();
    assert_eq!(steer.state, ReceiptState::HandedToHost);
    provider.release();
    runner.pump(&handle).unwrap();
    assert!(
        landed("b") && landed("s"),
        "b {:?}, s {:?}",
        state("b"),
        state("s")
    );
    assert!(provider.saw("STEER_SYNTHETIC_USER"));
    // When the held turn ended, the runner started a new turn for the queued delivery.
    runner.pump(&handle).unwrap();
    assert!(
        landed("q"),
        "queued delivery did not land: {:?}",
        state("q")
    );

    // An interrupt that stops the turn before it finishes withdraws the queued delivery
    // the runner was still keeping.
    let previous = provider.hold_next();
    runner
        .submit(
            &handle,
            request("c", DeliveryClass::Steer, "INTERRUPT_SYNTHETIC_USER"),
        )
        .unwrap();
    provider.wait_arrival(previous);
    runner
        .submit(
            &handle,
            request("w", DeliveryClass::Queue, "WITHDRAWN_SYNTHETIC_USER"),
        )
        .unwrap();
    runner.interrupt_session(&handle).unwrap();
    assert_eq!(
        state("w"),
        ReceiptState::NotSent {
            reason: NotSentReason::WithdrawnByInterrupt
        }
    );
    assert!(
        landed("c"),
        "interrupted turn's own input: {:?}",
        state("c")
    );
    provider.release();
    assert!(!provider.saw("WITHDRAWN_SYNTHETIC_USER"));

    // A refused steer leaves the process usable. The turn finishes inside Codex before the
    // runner reads its end, so the runner's steer names a turn that is no longer running.
    // The host's pre-request audit reads that end first, so usually the protocol reader
    // refuses the steer before writing; if the steer wins the race, Codex answers -32600.
    let previous = provider.arrived.load(Ordering::SeqCst);
    let started = runner
        .submit(
            &handle,
            request("e", DeliveryClass::Steer, "ENDING_SYNTHETIC_USER"),
        )
        .unwrap();
    assert!(
        provider.arrived_after(previous),
        "no model request for e: {started:?}, liveness {:?}",
        runner.liveness(&handle)
    );
    thread::sleep(Duration::from_secs(2));
    let stale = runner
        .submit(&handle, request("x", DeliveryClass::Steer, "MUST_NOT_LAND"))
        .unwrap();
    assert_eq!(
        stale.state,
        ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused {
                refusal: DeliverError::SteerUnsupported
            }
        }
    );
    runner.pump(&handle).unwrap();
    runner
        .submit(
            &handle,
            request("f", DeliveryClass::Steer, "AFTER_REFUSAL_SYNTHETIC_USER"),
        )
        .unwrap();
    runner.pump(&handle).unwrap();
    assert!(
        landed("e") && landed("f"),
        "e {:?}, f {:?}",
        state("e"),
        state("f")
    );
    assert!(!provider.saw("MUST_NOT_LAND"));

    // The process dies after Codex took a steer; a new process on the reopened private root
    // resumes the thread and settles the steer from `thread/read`.
    let previous = provider.hold_next();
    runner
        .submit(
            &handle,
            request("h", DeliveryClass::Steer, "BEFORE_DEATH_SYNTHETIC_USER"),
        )
        .unwrap();
    provider.wait_arrival(previous);
    let handed = runner
        .submit(
            &handle,
            request("k", DeliveryClass::Steer, "STEER_BEFORE_DEATH"),
        )
        .unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    // Answer the held request: Codex records the steer, then sends its next request, held.
    let answered = provider.release_arrived();
    provider.wait_arrival(answered);
    thread::sleep(Duration::from_millis(500));
    let identity = launcher.launched().last().unwrap().clone();
    assert!(thalamus_harness::process_identity::signal_process(&identity, libc::SIGKILL).unwrap());
    thread::sleep(Duration::from_secs(1));
    // The next handoff finds the process dead before writing; the delivery waits.
    let waiting = runner
        .submit(
            &handle,
            request("r", DeliveryClass::Steer, "AFTER_RESUME_SYNTHETIC_USER"),
        )
        .unwrap();
    assert_eq!(waiting.state, ReceiptState::Accepted);
    assert_eq!(state("k"), ReceiptState::OutcomeUnknown);
    provider.release();
    let resumed = runner
        .attach(
            &host(),
            LaunchMode::Resume {
                thread: handle.native_id.clone(),
                locator: None,
            },
        )
        .unwrap();
    assert_eq!(resumed, handle);
    assert_eq!(launcher.launched().len(), 2);
    assert!(
        landed("k"),
        "steer was not settled from history: {:?}",
        state("k")
    );
    let resolved = lock(&changes)
        .iter()
        .any(|c| c.receipt.request.delivery_id.0 == "k" && c.resolves_unknown());
    assert!(
        resolved,
        "landing was not reported as resolving outcome_unknown"
    );
    runner.pump(&handle).unwrap();
    assert!(
        landed("r"),
        "delivery held across the death: {:?}",
        state("r")
    );
    runner.close(&handle).unwrap();
    for id in launcher.launched() {
        assert_eq!(
            unsafe { libc::kill(-(id.group as i32), 0) },
            -1,
            "owned process group survived"
        );
    }
}
