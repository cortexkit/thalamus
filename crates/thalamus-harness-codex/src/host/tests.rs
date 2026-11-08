#![cfg(target_os = "linux")]
use super::*;
use std::io::BufRead;

/// Launch deadline for a scripted (fake) Codex host. These tests check what a launch
/// refuses, not how fast a host starts. On a heavily loaded machine running the whole
/// workspace's tests in parallel, merely starting the Python fake has taken over 3
/// seconds, so a short deadline failed them for the wrong reason. A passing launch
/// returns as soon as the handshake completes, so a long deadline costs nothing.
const SCRIPTED_LAUNCH_DEADLINE: Duration = Duration::from_secs(30);
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(unix)]
use thalamus_harness::test_support::write_fixture_executable;

#[test]
#[cfg(target_os = "linux")]
fn fixture_executable_is_not_busy_while_an_unrelated_child_waits_to_exec() {
    use std::io;
    use std::os::unix::process::CommandExt;
    let scratch = tempfile::tempdir().unwrap();
    let executable = scratch.path().join("fixture");
    std::thread::scope(|scope| {
        let mut paused_child = None;
        write_fixture_executable(&executable, "#!/bin/sh\nexit 0\n", || {
            use std::os::fd::AsRawFd;
            let (mut ready, notify) = io::pipe().unwrap();
            let (resume, release) = io::pipe().unwrap();
            let release_fd = release.as_raw_fd();
            let child = scope.spawn(move || {
                let notify_fd = notify.as_raw_fd();
                let resume_fd = resume.as_raw_fd();
                let mut command = Command::new("/bin/true");
                // Only async-signal-safe syscalls run between fork and exec. Closing
                // the parent's release pipe lets this child exec even if the test panics.
                unsafe {
                    command.pre_exec(move || {
                        libc::close(release_fd);
                        if libc::write(notify_fd, b"x".as_ptr().cast(), 1) != 1 {
                            return Err(io::Error::last_os_error());
                        }
                        let mut byte = 0u8;
                        while libc::read(resume_fd, (&mut byte as *mut u8).cast(), 1) < 0 {
                            let error = io::Error::last_os_error();
                            if error.kind() != io::ErrorKind::Interrupted {
                                return Err(error);
                            }
                        }
                        Ok(())
                    });
                }
                assert!(command.status().unwrap().success());
            });
            paused_child = Some((release, child));
            io::Read::read_exact(&mut ready, &mut [0u8]).unwrap();
        });
        // Keep the unrelated child before exec until the newly written fixture has run.
        // Closing the parent's writer alone would not close that child's inherited copy.
        let status = Command::new(&executable).status();
        assert!(
            status.as_ref().is_ok_and(|status| status.success()),
            "fixture exec must succeed while an unrelated fork is paused: {status:?}"
        );
        drop(paused_child);
    });
}

/// The host shares the module's process group, so its stop signals only the host's own PID.
/// A TERM-immune descendant is left running for the module's containment to end, and the stop
/// still signals before it reaps, even when the host itself exited first.
#[cfg(unix)]
#[test]
fn stop_leaves_descendants_to_the_containment_after_host_exit() {
    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "trap '' TERM; sleep 30 & echo $!; sleep 0.2"])
        .stdout(Stdio::piped());
    let mut owner = ProcessOwner::spawn(&mut cmd).unwrap();
    let mut stdout = BufReader::new(owner.child.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let child: u32 = line.trim().parse().unwrap();
    // Read while the host that started it is still its parent, so this is the test's own.
    let descendant = identity::read_identity(child).unwrap().unwrap();
    assert_eq!(descendant.group, owner.identity.group);
    let deadline = Instant::now() + Duration::from_secs(3);
    while identity::read_identity(owner.identity.pid)
        .unwrap()
        .is_some()
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        identity::read_identity(owner.identity.pid)
            .unwrap()
            .is_none(),
        "host did not exit"
    );
    // Noticing the exit must not reap the host: the stop still signals it first.
    let _ = owner.exit_reason();
    let owned = owner.child.process();
    owner.stop().unwrap();
    let journal = owned.journal();
    let left = identity::read_identity(child).unwrap();
    if left.is_some() {
        identity::signal_process(&descendant, identity::KILL).unwrap();
    }
    assert_eq!(
        journal,
        [
            identity::ProcessEvent::Signalled(identity::TERM),
            identity::ProcessEvent::Signalled(identity::KILL),
            identity::ProcessEvent::Reaped
        ],
        "every signal must come before the reap"
    );
    assert_eq!(
        left,
        Some(descendant),
        "the host's stop signalled a descendant in the module's group"
    );
}

#[cfg(unix)]
#[test]
fn owner_drop_kills_a_live_host() {
    let mut cmd = Command::new("/bin/sleep");
    cmd.arg("30");
    let owner = ProcessOwner::spawn(&mut cmd).unwrap();
    let id = owner.identity.clone();
    drop(owner);
    assert!(identity::read_identity(id.pid).unwrap().is_none());
}

#[cfg(unix)]
#[test]
fn failed_initialize_and_deadline_stop_the_host() {
    for malformed in [true, false] {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let root = temp.path().join("sealed");
        let config = SealedConfig::create(
            &root,
            "http://127.0.0.1:41234/v1",
            &crate::config::test_front(),
        )
        .unwrap();
        let script = temp.path().join("fake-codex");
        let pid_file = temp.path().join("pid");
        let reply = if malformed {
            "printf '%s\\n' '{\"id\":1,\"result\":{\"userAgent\":\"test/0.144.0\",\"codexHome\":\"/wrong\"}}'"
        } else {
            ":"
        };
        write_fixture_executable(&script, &format!("#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'codex-cli 0.144.0'; sleep 0.02; exit; fi\necho $$ > '{}'\nread line\n{reply}\nexec sleep 30\n", pid_file.display()), || {});
        let result = Host::launch(
            &script,
            config,
            &InstanceToken::generate(),
            Duration::from_millis(500),
        );
        assert!(result.is_err());
        let pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(identity::read_identity(pid).unwrap().is_none());
    }
}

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
                worker.join().unwrap();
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
}
impl Drop for Provider {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.hold.store(false, Ordering::SeqCst);
        self.thread.take().unwrap().join().unwrap();
    }
}
fn serve(
    stream: TcpStream,
    stop: &AtomicBool,
    hold: &AtomicBool,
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
    bodies
        .lock()
        .unwrap()
        .push(serde_json::from_slice(&body).unwrap());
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
    // Interrupt intentionally closes a held connection before its response arrives.
    let _ = reader.get_mut().write_all(response.as_bytes());
}

fn until(host: &mut Host, method: &str) -> Value {
    loop {
        match host.next_event(Duration::from_secs(20)).unwrap() {
            Event::Notification { method: m, params } if m == method => return params,
            Event::ServerRequest { .. } => {
                panic!("unexpected reverse request in text-only live test")
            }
            _ => {}
        }
    }
}
fn start_turn(host: &mut Host, thread: &str, text: &str, n: u8) -> String {
    let result = host.call(Method::TurnStart, json!({"threadId":thread,"clientUserMessageId":format!("00000000-0000-4000-8000-{n:012}"),"input":[{"type":"text","text":text}]}), Duration::from_secs(20)).unwrap();
    until(host, "turn/started");
    result["turn"]["id"].as_str().unwrap().into()
}

#[test]
#[ignore = "requires THALAMUS_CODEX_BIN pointing at installed codex-cli 0.144.0; private fake Responses provider only"]
fn real_codex_private_host() {
    let binary = std::env::var_os("THALAMUS_CODEX_BIN")
        .expect("set THALAMUS_CODEX_BIN to the pinned installed Codex executable");
    let provider = Provider::start();
    // Codex must reach the session's module-tool front at startup (`required = true`).
    let front = crate::mcp::tests::LiveFront::start();
    // Scratch lives under TMPDIR rather than a fixed /tmp path, which a sandboxed shell
    // may not be allowed to write; the root's ancestors are audited like any root.
    let temp = tempfile::tempdir().unwrap();
    let config = SealedConfig::create(
        &temp.path().join("sealed"),
        &provider.url,
        &front.server.binding(),
    )
    .unwrap();
    let mut host = Host::launch(
        Path::new(&binary),
        config,
        &InstanceToken::generate(),
        Duration::from_secs(20),
    )
    .unwrap();
    let id = host.identity().clone();
    let result = host.call(Method::ThreadStart, json!({"cwd":host.workspace(),"model":"gpt-5.4","modelProvider":"thalamus","baseInstructions":"Private offline harness session.","approvalPolicy":"never","sandbox":"workspace-write"}), Duration::from_secs(20)).unwrap();
    let tid = result["thread"]["id"].as_str().unwrap();
    start_turn(&mut host, tid, "FIRST_SYNTHETIC_USER", 1);
    let end = until(&mut host, "turn/completed");
    assert_eq!(end["turn"]["status"], "completed");
    let previous = provider.hold_next();
    let active = start_turn(&mut host, tid, "HELD_SYNTHETIC_USER", 2);
    provider.wait_arrival(previous);
    let steer = host.call(Method::TurnSteer, json!({"threadId":tid,"expectedTurnId":active,"clientUserMessageId":"00000000-0000-4000-8000-000000000003","input":[{"type":"text","text":"STEER_SYNTHETIC_USER"}]}), Duration::from_secs(20)).unwrap();
    assert_eq!(steer["turnId"], active);
    provider.hold.store(false, Ordering::SeqCst);
    assert_eq!(
        until(&mut host, "turn/completed")["turn"]["status"],
        "completed"
    );
    assert!(provider
        .bodies
        .lock()
        .unwrap()
        .iter()
        .any(|body| body.to_string().contains("STEER_SYNTHETIC_USER")));
    let previous = provider.hold_next();
    let active = start_turn(&mut host, tid, "INTERRUPT_SYNTHETIC_USER", 4);
    provider.wait_arrival(previous);
    host.call(
        Method::TurnInterrupt,
        json!({"threadId":tid,"turnId":active}),
        Duration::from_secs(20),
    )
    .unwrap();
    assert_eq!(
        until(&mut host, "turn/completed")["turn"]["status"],
        "interrupted"
    );
    provider.hold.store(false, Ordering::SeqCst);
    host.stop().unwrap();
    assert!(identity::read_identity(id.pid).unwrap().is_none());
}

#[cfg(unix)]
#[test]
fn launch_refuses_poisoned_effective_layers() {
    let poisons: Value =
        serde_json::from_str(include_str!("../../fixtures/audit-poisons.json")).unwrap();
    for poison in poisons["poisons"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p.get("instructionSources").is_none())
    {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let config = SealedConfig::create(
            &temp.path().join("sealed"),
            "http://127.0.0.1:41234/v1",
            &crate::config::test_front(),
        )
        .unwrap();
        let mut audit = crate::config::clean_audit(&config);
        let mut skills = json!({"data":[{"cwd":config.workspace(),"skills":[],"errors":[]}]});
        if let Some(layer) = poison.get("layer") {
            audit["layers"].as_array_mut().unwrap().push(layer.clone());
        }
        if let Some(effective) = poison.get("effective") {
            for (key, value) in effective.as_object().unwrap() {
                audit["config"][key] = value.clone();
            }
        }
        if let Some(skill) = poison.get("skill") {
            skills["data"][0]["skills"] = json!([skill]);
        }
        let fixture = temp.path().join("fixture.json");
        let pid = temp.path().join("pid");
        std::fs::write(
            &fixture,
            json!({"config":audit,"skills":skills,"pidFile":pid}).to_string(),
        )
        .unwrap();
        let binary = temp.path().join("fake-codex");
        let script = format!(
            r#"#!/usr/bin/python3
import json, os, pathlib, sys, time
if sys.argv[1:] == ['--version']:
    print('codex-cli 0.144.0', flush=True)
    time.sleep(0.02)
    sys.exit(0)
f = json.loads(pathlib.Path({fixture:?}).read_text())
pathlib.Path(f['pidFile']).write_text(str(os.getpid()))
for line in sys.stdin:
    req = json.loads(line)
    if 'id' not in req: continue
    method = req['method']
    result = {{'initialize':{{'userAgent':'test/0.144.0','codexHome':os.environ['CODEX_HOME']}},'config/read':f['config'],'skills/list':f['skills']}}.get(method, {{}})
    print(json.dumps({{'id':req['id'],'result':result}}), flush=True)
"#,
            fixture = fixture.display().to_string()
        );
        write_fixture_executable(&binary, &script, || {});
        let launched = Host::launch(
            &binary,
            config,
            &InstanceToken::generate(),
            SCRIPTED_LAUNCH_DEADLINE,
        );
        let refused = launched.is_err();
        drop(launched);
        assert!(refused, "host accepted poison {}", poison["name"]);
        let pid: u32 = std::fs::read_to_string(pid).unwrap().parse().unwrap();
        assert!(identity::read_identity(pid).unwrap().is_none());
    }
}

/// A scripted app-server: `results` maps a method to its result, `errors` to a JSON-RPC
/// error object, and a request for `exit_on` makes it exit without answering. Its
/// `config/read` and `skills/list` replies are the clean audit fixtures
/// (`effective-clean.json`), pointed at this sealed root.
#[cfg(unix)]
fn scripted_host(temp: &Path, results: Value, errors: Value, exit_on: &str) -> Host {
    scripted_host_mode(temp, results, errors, exit_on, false)
}

#[cfg(unix)]
fn scripted_host_mode(
    temp: &Path,
    results: Value,
    errors: Value,
    exit_on: &str,
    owner_death: bool,
) -> Host {
    let config = SealedConfig::create(
        &temp.join("sealed"),
        "http://127.0.0.1:41234/v1",
        &crate::config::test_front(),
    )
    .unwrap();
    let audit = crate::config::clean_audit(&config);
    let skills = json!({"data":[{"cwd":config.workspace(),"skills":[],"errors":[]}]});
    let mut table = json!({"config/read": audit, "skills/list": skills});
    for (method, result) in results.as_object().unwrap() {
        table[method] = result.clone();
    }
    let fixture = temp.join("fixture.json");
    std::fs::write(
        &fixture,
        json!({"results": table, "errors": errors, "exitOn": exit_on}).to_string(),
    )
    .unwrap();
    let binary = temp.join("fake-codex");
    let script = format!(
        r#"#!/usr/bin/python3
import json, os, pathlib, sys, time, signal
if sys.argv[1:] == ['--version']:
    print('codex-cli 0.144.0', flush=True)
    time.sleep(0.02)
    sys.exit(0)
f = json.loads(pathlib.Path({fixture:?}).read_text())
if {owner_death}:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.alarm(8)
for line in sys.stdin:
    req = json.loads(line)
    if 'id' not in req: continue
    method = req['method']
    if method == f['exitOn']: sys.exit(0)
    if method in f['errors']:
        print(json.dumps({{'id':req['id'],'error':f['errors'][method]}}), flush=True)
        continue
    result = {{'initialize':{{'userAgent':'test/0.144.0','codexHome':os.environ['CODEX_HOME']}}}}.get(method) or f['results'].get(method, {{}})
    print(json.dumps({{'id':req['id'],'result':result}}), flush=True)
if {owner_death}: time.sleep(8)
"#,
        owner_death = u8::from(owner_death),
        fixture = fixture.display().to_string()
    );
    write_fixture_executable(&binary, &script, || {});
    Host::launch(
        &binary,
        config,
        &InstanceToken::generate(),
        SCRIPTED_LAUNCH_DEADLINE,
    )
    .unwrap()
}

#[cfg(target_os = "linux")]
#[test]
fn owner_sigkill_stops_the_codex_host() {
    use thalamus_harness::test_support::owner_death;
    let scratch = tempfile::tempdir().unwrap();
    let Some(ready) = owner_death::run(
        "host::tests::owner_sigkill_stops_the_codex_host",
        scratch.path(),
    ) else {
        return;
    };
    let host = scripted_host_mode(scratch.path(), json!({}), json!({}), "", true);
    owner_death::publish_and_park(&ready, &[host.identity().clone()]);
}

#[cfg(target_os = "linux")]
fn signal_ack(signal: i32) {
    let scratch = tempfile::tempdir().unwrap();
    let mut host = scripted_host_mode(scratch.path(), json!({}), json!({}), "", true);
    let group = host.owner.child.process();
    thalamus_harness::test_support::assert_supervisor_signal_ack(
        signal,
        |signal| group.signal(signal),
        || {
            group.reap().unwrap();
        },
    );
    host.stop().unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn term_signal_ack_is_exact() {
    signal_ack(identity::TERM);
}
#[cfg(target_os = "linux")]
#[test]
fn kill_signal_ack_is_exact() {
    signal_ack(identity::KILL);
}
#[cfg(target_os = "linux")]
#[test]
fn stop_signal_ack_is_exact() {
    signal_ack(identity::STOP);
}

#[cfg(unix)]
#[test]
fn rejected_reply_and_event_deadline_keep_the_host_running() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let turn =
        json!({"id":"U","status":"inProgress","items":[],"itemsView":"notLoaded","error":null});
    let mut host = scripted_host(
        temp.path(),
        json!({
            "thread/start": {"thread":{"id":"T","turns":[]},"instructionSources":[],"approvalPolicy":"never","sandbox":SANDBOX_REPLY.clone()},
            "turn/start": {"turn": turn},
            "thread/read": {"thread":{"id":"T","turns":[]}},
        }),
        json!({"turn/steer": {"code":-32600,"message":"expected active turn id U but found V"}}),
        "turn/interrupt",
    );
    let pins = json!({"cwd":host.workspace(),"model":"gpt-5.4","modelProvider":"thalamus","baseInstructions":"Private offline harness session.","approvalPolicy":"never","sandbox":"workspace-write"});
    let t = Duration::from_secs(3);
    host.call(Method::ThreadStart, pins, t).unwrap();
    let input = json!([{"type":"text","text":"FIRST_SYNTHETIC_USER"}]);
    host.call(Method::TurnStart, json!({"threadId":"T","clientUserMessageId":"00000000-0000-4000-8000-000000000001","input":input}), t).unwrap();
    let steer = |expected: &str| json!({"threadId":"T","expectedTurnId":expected,"clientUserMessageId":"00000000-0000-4000-8000-000000000002","input":[{"type":"text","text":"MUST_NOT_LAND"}]});
    assert_eq!(
        host.call(Method::TurnSteer, steer("U"), t),
        Err(HostError::Rejected {
            code: -32600,
            message: "expected active turn id U but found V".into()
        })
    );
    assert!(host.is_alive(), "a JSON-RPC refusal stopped the host");
    assert!(matches!(
        host.call(Method::TurnSteer, steer("not-the-active-turn"), t),
        Err(HostError::Refused(_))
    ));
    assert!(host.is_alive(), "a local refusal stopped the host");
    assert_eq!(
        host.next_event(Duration::from_millis(100)).err(),
        Some(HostError::Timeout)
    );
    assert!(host.is_alive(), "an event deadline stopped the host");
    host.call(
        Method::ThreadRead,
        json!({"threadId":"T","includeTurns":true}),
        t,
    )
    .unwrap();
    let pid = host.identity().pid;
    assert!(matches!(
        host.call(
            Method::TurnInterrupt,
            json!({"threadId":"T","turnId":"U"}),
            t
        ),
        Err(HostError::Transport(_))
    ));
    assert!(!host.is_alive());
    assert_eq!(
        host.call(
            Method::ThreadRead,
            json!({"threadId":"T","includeTurns":true}),
            t
        ),
        Err(HostError::Stopped)
    );
    assert!(identity::read_identity(pid).unwrap().is_none());
}

/// The runtime sandbox codex-cli 0.144.0 reported in a live `thread/start` reply for the
/// sealed config.
static SANDBOX_REPLY: std::sync::LazyLock<Value> = std::sync::LazyLock::new(
    || json!({"type":"workspaceWrite","writableRoots":[],"networkAccess":false,"excludeTmpdirEnvVar":true,"excludeSlashTmp":true}),
);

/// A thread whose reported runtime sandbox or approval policy differs from the sealed one is
/// refused and the process group stopped, even though the config audit passed.
#[cfg(unix)]
#[test]
fn thread_with_an_unexpected_runtime_sandbox_is_refused() {
    let mut network = SANDBOX_REPLY.clone();
    network["networkAccess"] = json!(true);
    let mut roots = SANDBOX_REPLY.clone();
    roots["writableRoots"] = json!(["/"]);
    for (sandbox, approval) in [
        (json!({"type":"dangerFullAccess"}), "never"),
        (json!({"type":"readOnly"}), "never"),
        (network, "never"),
        (roots, "never"),
        (SANDBOX_REPLY.clone(), "on-request"),
    ] {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let mut host = scripted_host(
            temp.path(),
            json!({"thread/start": {"thread":{"id":"T","turns":[]},"instructionSources":[],"approvalPolicy":approval,"sandbox":sandbox}}),
            json!({}),
            "",
        );
        let pins = json!({"cwd":host.workspace(),"model":"gpt-5.4","modelProvider":"thalamus","baseInstructions":"Private offline harness session.","approvalPolicy":"never","sandbox":"workspace-write"});
        let started = host.call(Method::ThreadStart, pins, Duration::from_secs(3));
        assert!(
            matches!(&started, Err(HostError::Policy(m)) if m.starts_with("unexpected thread sandbox")),
            "{started:?}"
        );
        assert!(!host.is_alive());
    }
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let mut host = scripted_host(
        temp.path(),
        json!({"thread/start": {"thread":{"id":"T","turns":[]},"instructionSources":[],"approvalPolicy":"never","sandbox":SANDBOX_REPLY.clone()}}),
        json!({}),
        "",
    );
    let pins = json!({"cwd":host.workspace(),"model":"gpt-5.4","modelProvider":"thalamus","baseInstructions":"Private offline harness session.","approvalPolicy":"never","sandbox":"workspace-write"});
    host.call(Method::ThreadStart, pins, Duration::from_secs(3))
        .unwrap();
    assert_eq!(
        host.tool_policy().map(|p| p.sandbox_mode.as_str()),
        Some("workspace-write")
    );
}

#[cfg(unix)]
#[test]
fn resume_must_stay_in_this_workspace() {
    for outside in [false, true] {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let workspace = std::fs::canonicalize(temp.path())
            .unwrap()
            .join("sealed/workspace");
        let cwd = if outside {
            json!("/private/elsewhere")
        } else {
            json!(workspace)
        };
        let mut host = scripted_host(
            temp.path(),
            json!({"thread/resume": {"cwd": cwd, "thread": {"id":"T","cwd": workspace,"turns":[]}}}),
            json!({}),
            "",
        );
        let resumed = host.call(
            Method::ThreadResume,
            json!({"threadId":"T"}),
            Duration::from_secs(3),
        );
        if outside {
            assert!(matches!(resumed, Err(HostError::Policy(_))));
            assert!(!host.is_alive());
        } else {
            resumed.unwrap();
            assert!(host.is_alive());
        }
    }
}
