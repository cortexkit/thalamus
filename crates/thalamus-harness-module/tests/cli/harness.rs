//! The built program as `ck-harness`, against a daemon that is only a socket: what a person
//! sees, the exit codes, and that the request comes from the program itself.

use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{authenticate_server, connection_file, read_frame, write_frame};

/// The program under its second name, in a folder of its own.
fn second_name(folder: &Path) -> PathBuf {
    let program = folder.join(if cfg!(windows) {
        "ck-harness.exe"
    } else {
        "ck-harness"
    });
    // Tests beside this one start processes, and a plain copy could still be open in one.
    let staged = std::fs::File::open(super::staged_harness()).unwrap();
    thalamus_harness::test_support::write_executable(&program, staged).unwrap();
    program
}

struct Daemon {
    connection: PathBuf,
    methods: Arc<Mutex<Vec<String>>>,
    /// The program's own port of the connection each request came on.
    #[cfg_attr(
        not(target_os = "linux"),
        expect(
            dead_code,
            reason = "only the Linux test finds the process that holds the port"
        )
    )]
    asked: mpsc::Receiver<u16>,
    /// Lets the request that `asked` told about be answered.
    answer: tokio::sync::mpsc::UnboundedSender<()>,
}

/// Answers the module's requests with `answers` in order, the last one again and again.
/// An object with a `code` is a refusal.
fn daemon(folder: &Path, answers: Vec<Value>) -> Daemon {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let info = subc_transport::ConnectionInfo {
        schema: 1,
        wire_version: Some(subc_protocol::PROTOCOL_VERSION),
        endpoints: vec![subc_transport::Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: subc_transport::generate_key().unwrap(),
        daemon_id: subc_transport::generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.49.3".into(),
    };
    let connection = folder.join("connection.json");
    connection_file::write_atomic(&connection, &info).unwrap();
    let methods = Arc::new(Mutex::new(Vec::new()));
    let (ask, asked) = mpsc::channel();
    let (answer, mut allowed) = tokio::sync::mpsc::unbounded_channel();
    let seen = methods.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let (mut peer, address) = listener.accept().await.unwrap();
            authenticate_server(
                &mut peer,
                &info.key,
                &info.daemon_id,
                &info.daemon_ver,
                Duration::from_secs(10),
            )
            .await
            .unwrap();
            let mut answers = answers.into_iter().peekable();
            while let Ok(Some(request)) = read_frame(&mut peer).await {
                if request.header.ty != FrameType::Request {
                    continue;
                }
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let reply = if request.header.channel == 0 {
                    match body["op"].as_str().unwrap() {
                        "server.describe" => json!({"op": "server.describe", "protocol_ver": 2,
                            "subc_ops": ["route.open"], "capabilities": [],
                            "connected_clients": 1}),
                        "route.open" => {
                            assert_eq!(body["target"]["module_id"], "thalamus-harness");
                            json!({"op": "route.open", "route_channel": 7, "route_epoch": 1})
                        }
                        other => panic!("unexpected control request {other}"),
                    }
                } else {
                    let method = body["method"].as_str().unwrap().to_owned();
                    let first = {
                        let mut methods = seen.lock().unwrap();
                        methods.push(method);
                        methods.len() == 1
                    };
                    if first {
                        ask.send(address.port()).unwrap();
                        allowed.recv().await.unwrap();
                    }
                    let next = answers.next().unwrap();
                    if answers.peek().is_none() {
                        answers = vec![next.clone()].into_iter().peekable();
                    }
                    next
                };
                let kind = if reply["code"].is_string() {
                    FrameType::Error
                } else {
                    FrameType::Response
                };
                let reply = Frame::build(
                    kind,
                    Flags(0),
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    serde_json::to_vec(&reply).unwrap(),
                )
                .unwrap();
                if write_frame(&mut peer, &reply).await.is_err() {
                    return;
                }
            }
        });
    });
    Daemon {
        connection,
        methods,
        asked,
        answer,
    }
}

fn start(program: &Path, args: &[&str], daemon: &Daemon, stdin: Stdio) -> Child {
    Command::new(program)
        .args(args)
        .arg("--subc")
        .arg(&daemon.connection)
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

fn run(args: &[&str], answers: Vec<Value>) -> (Output, Vec<String>) {
    let folder = super::scratch::scratch("harness-command");
    let daemon = daemon(&folder, answers);
    daemon.answer.send(()).unwrap();
    let child = start(&second_name(&folder), args, &daemon, Stdio::null());
    let output = child.wait_with_output().unwrap();
    let methods = daemon.methods.lock().unwrap().clone();
    (output, methods)
}

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap()
}

fn row(members: Value) -> Value {
    let mut row = json!({"harness": "claude-code", "sign_ins": ["oauth:anthropic"],
        "state": "not_installed", "download_bytes": 210_000_000});
    for (name, value) in members.as_object().unwrap() {
        row[name] = value.clone();
    }
    row
}

fn installed(members: Value) -> Value {
    json!({"result": row(members)})
}

fn status(members: Value) -> Value {
    json!({"result": {"harnesses": [
        row(members),
        {"harness": "antigravity", "state": "not_installed", "sign_ins": ["antigravity:google"]},
    ]}})
}

fn loading(received: u64) -> Value {
    json!({"state": "installing", "received_bytes": received, "total_bytes": 210_000_000})
}

fn ready() -> Value {
    json!({"state": "ready", "source": "thalamus", "version": "2.1.358"})
}

fn nobody_to_ask() -> Value {
    json!({"code": "operator_presence_unavailable", "message": "no operator surface",
        "detail": {"reason": "operator_prompt_setup_required"}})
}

#[test]
fn the_second_name_runs_harness_and_other_names_need_the_word() {
    let folder = super::scratch::scratch("harness-name");
    let help = |program: &Path, args: &[&str]| {
        let output = Command::new(program).args(args).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        text(&output.stdout).to_owned()
    };
    let second = help(&second_name(&folder), &["install", "--help"]);
    assert!(
        second.starts_with("Usage: ck harness install claude-code|antigravity|opencode|pi"),
        "{second}"
    );
    let first = help(&super::staged_harness(), &["harness", "install", "--help"]);
    assert!(
        first.starts_with("Usage: ck-thalamus-harness harness install "),
        "{first}"
    );
    let output = Command::new(super::staged_harness())
        .arg("status")
        .output()
        .unwrap();
    assert!(text(&output.stderr).contains("unknown argument: status"));
}

#[test]
fn wrong_arguments_exit_with_two_and_a_missing_service_with_one() {
    let folder = super::scratch::scratch("harness-arguments");
    let program = second_name(&folder);
    let missing = folder.join("no-connection.json");
    for args in [&[][..], &["install"], &["install", "codex"], &["update"]] {
        let output = Command::new(&program).args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty());
        assert!(text(&output.stderr).contains("Try 'ck harness --help'"));
    }
    for args in [&["status"][..], &["install", "claude-code", "--json"]] {
        let output = Command::new(&program)
            .args(args)
            .arg("--subc")
            .arg(&missing)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty());
        assert!(text(&output.stderr).starts_with("No CortexKit service can be reached"));
    }
}

#[test]
fn an_install_ends_with_the_version_and_zero() {
    let answers = || {
        vec![
            installed(json!({"state": "installing", "received_bytes": 0})),
            status(loading(120_000_000)),
            status(ready()),
        ]
    };
    let (output, methods) = run(&["install", "claude-code"], answers());
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert_eq!(
        text(&output.stdout),
        "Downloading Claude Code: 0 of 210 MB\n\
         Downloading Claude Code: 120 of 210 MB\n\
         Claude Code 2.1.358 is installed.\n"
    );
    assert!(output.stderr.is_empty());
    assert_eq!(
        methods,
        ["harness.install", "harness.status", "harness.status"]
    );

    let (output, _) = run(&["install", "claude-code", "--json"], answers());
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let lines: Vec<Value> = text(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines, answers());
    assert!(output.stderr.is_empty());
}

#[cfg(unix)]
#[test]
fn install_with_an_already_closed_json_reader_follows_the_install_to_completion() {
    let folder = super::scratch::scratch("harness-install-closed-reader");
    let daemon = daemon(
        &folder,
        vec![
            installed(json!({"state": "installing", "received_bytes": 0})),
            status(ready()),
        ],
    );
    daemon.answer.send(()).unwrap();
    let output = Command::new(second_name(&folder))
        .env_clear()
        .args(["install", "claude-code", "--json", "--subc"])
        .arg(&daemon.connection)
        .stdin(Stdio::null())
        .stdout(super::closed_reader())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(
        *daemon.methods.lock().unwrap(),
        ["harness.install", "harness.status"]
    );
    let error = text(&output.stderr);
    assert!(
        error.contains("completed, but couldn't write the JSON output"),
        "{error}"
    );
    assert!(!error.contains("panicked"), "{error}");
}

#[cfg(unix)]
#[test]
fn install_with_an_already_closed_report_reader_keeps_the_install_result() {
    let folder = super::scratch::scratch("harness-install-closed-report");
    let daemon = daemon(
        &folder,
        vec![
            installed(json!({"state": "installing", "received_bytes": 0})),
            status(ready()),
        ],
    );
    daemon.answer.send(()).unwrap();
    let output = Command::new(second_name(&folder))
        .env_clear()
        .args(["install", "claude-code", "--subc"])
        .arg(&daemon.connection)
        .stdin(Stdio::null())
        .stdout(super::closed_reader())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert_eq!(
        *daemon.methods.lock().unwrap(),
        ["harness.install", "harness.status"]
    );
    assert!(output.stderr.is_empty(), "{output:?}");
}

#[test]
fn a_refused_confirmation_is_a_sentence_and_one() {
    let (output, methods) = run(&["install", "claude-code"], vec![nobody_to_ask()]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty());
    assert_eq!(
        text(&output.stderr),
        "\"Verify it's you\" isn't set up on this computer. Run `ck setup operator-prompt`, then run this command again.\n"
    );
    assert_eq!(methods, ["harness.install"], "it isn't asked again");
    let (output, _) = run(&["install", "claude-code", "--json"], vec![nobody_to_ask()]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        nobody_to_ask()
    );
}

/// The daemon asks for a password in the terminal of the process that sent the request,
/// so until its answer that process leaves the terminal alone, and it is the one `ck`
/// started, not a child of it.
#[cfg(target_os = "linux")]
#[test]
fn while_the_question_is_open_the_program_itself_waits_and_touches_no_terminal() {
    use std::{fs::File, io::Seek};
    for args in [
        &["install", "claude-code"][..],
        &["remove", "claude-code", "--json"],
    ] {
        let folder = super::scratch::scratch("harness-waiting");
        let daemon = daemon(&folder, vec![nobody_to_ask()]);
        // The child shares this file's position, so a read by it would move it.
        let input = folder.join("input");
        std::fs::write(&input, "a password\n").unwrap();
        let mut input = File::open(&input).unwrap();
        let output = folder.join("output");
        let shown = File::create(&output).unwrap();
        let mut child = Command::new(second_name(&folder))
            .args(args)
            .arg("--subc")
            .arg(&daemon.connection)
            .stdin(input.try_clone().unwrap())
            .stdout(shown.try_clone().unwrap())
            .stderr(shown)
            .spawn()
            .unwrap();
        let port = daemon.asked.recv_timeout(Duration::from_secs(60)).unwrap();
        // Longer than the time between two looks at an install's progress.
        std::thread::sleep(Duration::from_millis(1500));
        assert!(holds_port(child.id(), port), "another process asked");
        assert!(child.try_wait().unwrap().is_none());
        assert_eq!(std::fs::read_to_string(&output).unwrap(), "");
        assert_eq!(input.stream_position().unwrap(), 0);
        daemon.answer.send(()).unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(1));
        assert_eq!(input.stream_position().unwrap(), 0);
        assert!(!std::fs::read_to_string(&output).unwrap().is_empty());
    }
}

/// Whether process `pid` holds a TCP socket on local `port`. Linux gives the same local port
/// to connections with different peers, so another program's can be listed beside it.
#[cfg(target_os = "linux")]
fn holds_port(pid: u32, port: u16) -> bool {
    let table = std::fs::read_to_string("/proc/net/tcp").unwrap();
    let local = format!("0100007F:{port:04X}");
    let sockets: Vec<_> = table
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .filter(|fields| fields.get(1) == Some(&&*local))
        .map(|fields| PathBuf::from(format!("socket:[{}]", fields[9])))
        .collect();
    assert!(!sockets.is_empty(), "the connection is listed");
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .flatten()
        .any(|fd| std::fs::read_link(fd.path()).is_ok_and(|link| sockets.contains(&link)))
}

#[cfg(unix)]
#[test]
fn ctrl_c_leaves_the_install_running_and_says_so() {
    let folder = super::scratch::scratch("harness-ctrl-c");
    let daemon = daemon(
        &folder,
        vec![
            installed(json!({"state": "installing", "received_bytes": 0})),
            status(loading(1_000_000)),
        ],
    );
    daemon.answer.send(()).unwrap();
    let child = start(
        &second_name(&folder),
        &["install", "claude-code"],
        &daemon,
        Stdio::null(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while daemon.methods.lock().unwrap().len() < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "no progress was asked"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let killed = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(text(&output.stdout).ends_with(
        "The install of Claude Code goes on without this command. Run `ck harness status` to see how far it is.\n"
    ));
    let methods = daemon.methods.lock().unwrap();
    assert!(methods[1..].iter().all(|method| method == "harness.status"));
}

/// Without this answer `ck` refuses to run `ck harness` at all, and `ck --help` doesn't list it.
#[test]
fn ck_takes_the_second_name_as_a_command_of_its_own() {
    let folder = tempfile::tempdir().unwrap();
    let program = second_name(folder.path());
    let answer = Command::new(program).arg("--ck-domain").output().unwrap();
    assert!(answer.status.success(), "{answer:?}");
    let said = String::from_utf8(answer.stdout).unwrap();
    assert_eq!(said.lines().count(), 1, "{said:?}");
    assert!(!said.trim().is_empty());
    assert!(answer.stderr.is_empty());
}
