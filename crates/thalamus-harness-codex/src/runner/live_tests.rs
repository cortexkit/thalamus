//! The runner against a real codex-cli 0.144.0 app-server on the sealed `crate::host::Host`, with
//! a loopback fake Responses provider as the only model, so no credentials or quota are used
//! and the operator's Codex home is never read. Ignored in CI, which has no Codex: run it by
//! hand with `THALAMUS_CODEX_BIN` naming the pinned executable. It fails when that is unset
//! rather than passing without Codex.
use super::tests::{facts, host, open_ledger, Recheck, TestClock};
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
        let arrived = Arc::new(AtomicUsize::new(0));
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let (s, h, a, b) = (stop.clone(), hold.clone(), arrived.clone(), bodies.clone());
        let worker = thread::spawn(move || {
            let mut workers = Vec::new();
            while !s.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let (s, h, a, b) = (s.clone(), h.clone(), a.clone(), b.clone());
                        workers.push(thread::spawn(move || serve(stream, &s, &h, &a, &b)));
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
            arrived,
            bodies,
            thread: Some(worker),
        }
    }
    fn hold_next(&self) -> usize {
        self.hold.store(true, Ordering::SeqCst);
        self.arrived.load(Ordering::SeqCst)
    }
    fn release(&self) {
        self.hold.store(false, Ordering::SeqCst);
    }
    fn wait_arrival(&self, previous: usize) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.arrived.load(Ordering::SeqCst) <= previous && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(
            self.arrived.load(Ordering::SeqCst) > previous,
            "model request did not arrive"
        );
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
    arrived: &AtomicUsize,
    bodies: &Mutex<Vec<Value>>,
) {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut length = 0;
    let mut first = String::new();
    reader.read_line(&mut first).unwrap();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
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
    reader.read_exact(&mut body).unwrap();
    if first.starts_with("GET ") {
        let _ = reader.get_mut().write_all(
            b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"data\":[]}",
        );
        return;
    }
    lock(bodies).push(serde_json::from_slice(&body).unwrap());
    let n = arrived.fetch_add(1, Ordering::SeqCst) + 1;
    while hold.load(Ordering::SeqCst) && !stop.load(Ordering::SeqCst) {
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
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let (_store, ledger) = open_ledger(&temp.path().join("ledger.sqlite"));
    let launcher = Arc::new(HostLauncher {
        binary: binary.into(),
        root: temp.path().to_path_buf(),
        provider_url: provider.url.clone(),
        timeout: Duration::from_secs(20),
    });
    let runner = Runner::new(
        ledger.clone(),
        Arc::new(Recheck::default()),
        Arc::new(TestClock(AtomicU64::new(100))),
        launcher,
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
    runner.close(&handle).unwrap();
}
