use super::*;
use crate::owner_watch::OwnerWatch;
use crate::process_identity::{current_uid, proven_gone, read_identity};
use std::io::{BufRead, BufReader, PipeWriter};
use std::os::windows::io::AsHandle;
use std::process::{Command, Stdio};
use windows_sys::Win32::Foundation::{SetHandleInformation, HANDLE_FLAG_INHERIT};
use windows_sys::Win32::System::Console::SetConsoleCtrlHandler;

const ROLE: &str = "THALAMUS_WINDOWS_OWNERSHIP_FIXTURE";
const FIXTURE: &str = "process_identity::owned_windows::tests::windows_child_fixture";

unsafe extern "system" fn ignore_break(event: u32) -> i32 {
    i32::from(event == CTRL_BREAK_EVENT)
}

#[test]
fn windows_child_fixture() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    // SAFETY: the handler has static lifetime and does not access shared state.
    assert_ne!(unsafe { SetConsoleCtrlHandler(Some(ignore_break), 1) }, 0);
    match role.as_str() {
        "helper_handles" => {
            use std::io::Read as _;
            let mut args = std::env::var("THALAMUS_TEST_PIPE_VALUES")
                .unwrap()
                .split_whitespace()
                .map(|value| value.parse::<usize>().unwrap())
                .collect::<Vec<_>>()
                .into_iter();
            let sent = windows_forward_pipe(args.next().unwrap()).unwrap();
            let mut token = String::new();
            std::fs::File::from(sent)
                .read_to_string(&mut token)
                .unwrap();
            assert_eq!(token, "only the selected pipe");
            assert!(
                windows_forward_pipe(args.next().unwrap()).is_err(),
                "unlisted pipe leaked"
            );
            return;
        }
        "leaf" => {
            println!("leaf ready");
        }
        "parent" | "parent_exits" => {
            // One fixture deliberately exits before its child. Windows leaves no zombie;
            // the test opens its own handle to observe the child's eventual termination.
            #[allow(clippy::zombie_processes)]
            let mut leaf = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", FIXTURE, "--nocapture"])
                .env(ROLE, "leaf")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut lines = BufReader::new(leaf.stdout.take().unwrap()).lines();
            assert!(lines.any(|line| line.unwrap().ends_with("leaf ready")));
            std::fs::write("leaf.tmp", leaf.id().to_string()).unwrap();
            std::fs::rename("leaf.tmp", "leaf.pid").unwrap();
            io::copy(&mut io::stdin(), &mut io::sink()).unwrap();
            if role == "parent_exits" {
                // Deliberately leave the descendant running to test the job's stop boundary.
                return;
            }
            leaf.wait().unwrap();
        }
        "owner" => {
            io::copy(&mut io::stdin(), &mut io::sink()).unwrap();
            return;
        }
        other => panic!("unknown fixture role {other}"),
    }
    loop {
        std::thread::park();
    }
}

#[test]
fn helper_reexec_inherits_only_the_listed_pipes() {
    let (listed, mut writer) = io::pipe().unwrap();
    writer.write_all(b"only the selected pipe").unwrap();
    drop(writer);
    let (unlisted, mut writer) = io::pipe().unwrap();
    writer.write_all(b"not for this child").unwrap();
    drop(writer);
    let listed = windows_inheritable(listed.as_handle()).unwrap();
    let unlisted = windows_inheritable(unlisted.as_handle()).unwrap();
    let (input, writer) = io::pipe().unwrap();
    drop(writer);
    let input = windows_inheritable(input.as_handle()).unwrap();
    let (mut output, writer) = io::pipe().unwrap();
    let child_output = windows_inheritable(writer.as_handle()).unwrap();
    drop(writer);
    let values = format!(
        "{} {}",
        listed.as_raw_handle() as usize,
        unlisted.as_raw_handle() as usize
    );
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", FIXTURE, "--nocapture"])
        .env(ROLE, "helper_handles")
        .env("THALAMUS_TEST_PIPE_VALUES", values);
    let executable = Path::new(command.get_program());
    let args: Vec<_> = command.get_args().map(ToOwned::to_owned).collect();
    let env = windows_launch_environment(&command, false).unwrap();
    let mut child = WindowsHelperChild::spawn(WindowsLaunch {
        executable,
        args: &args,
        environment: Some(&env),
        working_dir: None,
        stdio: WindowsStdio {
            stdin: input.as_handle(),
            stdout: child_output.as_handle(),
            stderr: child_output.as_handle(),
        },
        inherited_handles: &[listed.as_handle()],
    })
    .unwrap();
    drop(child_output);
    let status = child.wait().unwrap();
    let mut diagnostics = String::new();
    std::io::Read::read_to_string(&mut output, &mut diagnostics).unwrap();
    assert!(status.success(), "{diagnostics}");
}

#[test]
fn opencode2_launch_keeps_legacy_startup_info_arguments_and_environment() {
    let (a, b) = io::pipe().unwrap();
    let (_, c) = io::pipe().unwrap();
    let startup = startup_info(
        [a.as_handle(), b.as_handle(), c.as_handle()],
        null_mut(),
        None,
    );
    let info = startup.StartupInfo;
    assert_eq!(info.cb, size_of::<STARTUPINFOEXW>() as u32);
    assert_eq!(info.dwFlags, STARTF_USESTDHANDLES);
    assert_eq!(info.hStdInput, a.as_raw_handle());
    assert_eq!(info.hStdOutput, b.as_raw_handle());
    assert_eq!(info.hStdError, c.as_raw_handle());
    assert_eq!(info.cbReserved2, 0);
    assert!(info.lpReserved2.is_null());

    let exe = Path::new(r"C:\Program Files\OpenCode\opencode.exe");
    let args = ["serve".into(), "--port".into(), "0".into()];
    let expected = "\"C:\\Program Files\\OpenCode\\opencode.exe\" \"serve\" \"--port\" \"0\"\0";
    assert_eq!(
        command_line(exe, &args).unwrap(),
        expected.encode_utf16().collect::<Vec<_>>()
    );
    let env = [
        ("THALAMUS_BRIDGE_URL".into(), "http://127.0.0.1:8000".into()),
        ("THALAMUS_BRIDGE_TOKEN_FD".into(), "128".into()),
    ];
    let expected = "THALAMUS_BRIDGE_TOKEN_FD=128\0THALAMUS_BRIDGE_URL=http://127.0.0.1:8000\0\0";
    assert_eq!(
        environment_block(&env).unwrap(),
        expected.encode_utf16().collect::<Vec<_>>()
    );
}

#[test]
#[ignore = "needs a native Windows Node 22.19 or newer (THALAMUS_TEST_NODE)"]
fn node_reads_the_inherited_token_from_descriptor_three() {
    let node = std::fs::canonicalize(std::env::var_os("THALAMUS_TEST_NODE").unwrap()).unwrap();
    let (stdin, mut writer) = io::pipe().unwrap();
    writer.write_all(b"RPC input").unwrap();
    drop(writer);
    let stdin = windows_inheritable(stdin.as_handle()).unwrap();
    let (mut output, writer) = io::pipe().unwrap();
    let stdout = windows_inheritable(writer.as_handle()).unwrap();
    drop(writer);
    let (mut errors, writer) = io::pipe().unwrap();
    let stderr = windows_inheritable(writer.as_handle()).unwrap();
    drop(writer);
    let (token, mut writer) = io::pipe().unwrap();
    writer.write_all(b"descriptor three token").unwrap();
    drop(writer);
    let token = windows_inheritable(token.as_handle()).unwrap();
    let script = r#"
        const assert = require('node:assert/strict');
        const fs = require('node:fs');
        const [major, minor] = process.versions.node.split('.').map(Number);
        assert(major > 22 || (major === 22 && minor >= 19), process.versions.node);
        assert.equal(fs.readFileSync(0, 'utf8'), 'RPC input');
        assert.equal(fs.readFileSync(3, 'utf8'), 'descriptor three token');
        fs.closeSync(3);
        process.stdout.write('RPC output');
        process.stderr.write('RPC errors');
    "#;
    let child = WindowsOwnedChild::spawn_recorded_with_pipe_fd3(
        WindowsLaunch {
            executable: &node,
            args: &["-e".into(), script.into()],
            environment: None,
            working_dir: None,
            stdio: WindowsStdio {
                stdin: stdin.as_handle(),
                stdout: stdout.as_handle(),
                stderr: stderr.as_handle(),
            },
            inherited_handles: &[token.as_handle()],
        },
        token.as_handle(),
        |_| Ok(()),
    )
    .unwrap();
    drop((stdout, stderr));
    let status = child.wait().unwrap();
    let mut error = String::new();
    std::io::Read::read_to_string(&mut errors, &mut error).unwrap();
    assert!(status.success(), "{error}");
    let mut answer = String::new();
    std::io::Read::read_to_string(&mut output, &mut answer).unwrap();
    assert_eq!(answer, "RPC output");
    assert_eq!(error, "RPC errors");
}

fn inheritable(handle: BorrowedHandle<'_>) {
    // SAFETY: this fixture owns the handle and keeps it live during the call.
    check(unsafe {
        SetHandleInformation(
            handle.as_raw_handle(),
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAG_INHERIT,
        )
    })
    .unwrap();
}

fn launch_fixture(
    role: &str,
    dir: &Path,
    record: impl FnOnce(&ProcessIdentity) -> io::Result<()>,
) -> (Result<WindowsOwnedChild, IdentityError>, PipeWriter) {
    let (reader, writer) = io::pipe().unwrap();
    let nul = std::fs::OpenOptions::new().write(true).open("NUL").unwrap();
    inheritable(reader.as_handle());
    inheritable(nul.as_handle());
    let mut env = vec![(ROLE.into(), role.into())];
    if let Some(root) = std::env::var_os("SystemRoot") {
        env.push(("SystemRoot".into(), root));
    }
    let result = WindowsOwnedChild::spawn_recorded(
        WindowsLaunch {
            executable: &std::env::current_exe().unwrap(),
            args: &["--exact".into(), FIXTURE.into(), "--nocapture".into()],
            environment: Some(&env),
            working_dir: Some(dir),
            stdio: WindowsStdio {
                stdin: reader.as_handle(),
                stdout: nul.as_handle(),
                stderr: nul.as_handle(),
            },
            inherited_handles: &[],
        },
        record,
    );
    (result, writer)
}

fn leaf_identity(dir: &Path) -> ProcessIdentity {
    let deadline = Instant::now() + Duration::from_secs(10);
    let pid_file = dir.join("leaf.pid");
    loop {
        match std::fs::read_to_string(&pid_file) {
            Ok(pid) => return read_identity(pid.parse().unwrap()).unwrap().unwrap(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                assert!(
                    Instant::now() < deadline,
                    "host never published its child's PID"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(other) => panic!("could not read host child's PID: {other}"),
        }
    }
}

fn wait_for_exit(watch: &OwnerWatch) {
    let deadline = Instant::now() + REAP_MARGIN;
    while !watch.has_exited().unwrap() {
        assert!(
            Instant::now() < deadline,
            "process handle never signalled exit"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn windows_identity_round_trips_kernel_creation_time_and_sid() {
    let pid = std::process::id();
    let identity = read_identity(pid).unwrap().unwrap();
    assert_eq!(identity.pid, pid);
    assert_ne!(identity.start.parse::<u64>().unwrap(), 0);
    assert!(identity.uid.starts_with("S-1-"));
    assert_eq!(identity.uid, current_uid().unwrap());
    assert_eq!(identity.group, 0);
    let round_trip: ProcessIdentity =
        serde_json::from_str(&serde_json::to_string(&identity).unwrap()).unwrap();
    assert_eq!(round_trip, identity);
    assert!(!proven_gone(&round_trip));
    for pid in 0..=4 {
        assert!(
            matches!(read_identity(pid), Err(IdentityError::Mismatch(refused)) if refused == pid)
        );
    }
}

#[test]
fn stale_creation_time_cannot_stop_the_host_or_its_child() {
    let dir = tempfile::tempdir().unwrap();
    let (host, writer) = launch_fixture("parent", dir.path(), |_| Ok(()));
    let mut host = host.unwrap();
    let leaf = leaf_identity(dir.path());
    let leaf_watch = OwnerWatch::open(&leaf).unwrap();
    let mut stale = host.identity().clone();
    stale.start = (stale.start.parse::<u64>().unwrap() - 1).to_string();
    assert!(proven_gone(&stale));
    assert!(!proven_gone(host.identity()));
    assert!(matches!(
        host.stop_recorded(&stale, || panic!("closed stdin on stale record")),
        Err(IdentityError::Mismatch(_))
    ));
    assert!(host.try_wait().unwrap().is_none());
    assert!(!leaf_watch.has_exited().unwrap());
    let live = host.identity().clone();
    assert_eq!(
        host.stop_recorded(&live, || drop(writer)).unwrap(),
        WindowsStopStep::Killed
    );
    wait_for_exit(&leaf_watch);
}

#[test]
fn job_stop_ends_both_processes_and_logs_stdin_break_terminate_in_order() {
    use std::cell::Cell;
    let dir = tempfile::tempdir().unwrap();
    let (host, writer) = launch_fixture("parent", dir.path(), |_| Ok(()));
    let mut host = host.unwrap();
    let leaf_watch = OwnerWatch::open(&leaf_identity(dir.path())).unwrap();
    assert!(!leaf_watch.has_exited().unwrap());
    let closed = Cell::new(None);
    let mut steps = Vec::new();
    let stopped = host
        .stop_with(
            || {
                drop(writer);
                closed.set(Some(Instant::now()));
            },
            |step, _| {
                assert!(
                    closed.get().is_some(),
                    "reported {step:?} before stdin closed"
                );
                steps.push((format!("{step:?}"), Instant::now()));
            },
        )
        .unwrap();
    assert_eq!(stopped, WindowsStopStep::Killed);
    assert_eq!(
        steps
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["StdinClosed", "Terminated", "Killed"]
    );
    assert!(steps[1].1.duration_since(closed.get().unwrap()) >= KEEPER_GRACE);
    assert!(steps[2].1.duration_since(steps[1].1) >= KEEPER_GRACE);
    assert!(host.try_wait().unwrap().is_some());
    wait_for_exit(&leaf_watch);
}

#[test]
fn owner_death_watch_waits_for_the_identity_it_opened() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, writer) = launch_fixture("owner", dir.path(), |_| Ok(()));
    let owner = owner.unwrap();
    let watch = OwnerWatch::open(owner.identity()).unwrap();
    assert!(!watch.has_exited().unwrap());
    let mut stale = owner.identity().clone();
    stale.start.push('0');
    assert!(OwnerWatch::open(&stale).unwrap().has_exited().unwrap());

    let (send, receive) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || send.send(watch.wait()).unwrap());
    drop(writer);
    receive
        .recv_timeout(Duration::from_secs(10))
        .unwrap()
        .unwrap();
    thread.join().unwrap();
    assert!(owner.wait().unwrap().success());
    assert!(proven_gone(owner.identity()));
}

#[test]
fn stdin_close_does_not_finish_the_ladder_if_a_descendant_survives() {
    let dir = tempfile::tempdir().unwrap();
    let (host, writer) = launch_fixture("parent_exits", dir.path(), |_| Ok(()));
    let mut host = host.unwrap();
    let leaf_watch = OwnerWatch::open(&leaf_identity(dir.path())).unwrap();
    assert!(!leaf_watch.has_exited().unwrap());
    assert_eq!(host.stop(|| drop(writer)).unwrap(), WindowsStopStep::Killed);
    assert!(host.wait().unwrap().success());
    wait_for_exit(&leaf_watch);
}

#[test]
fn record_failure_keeps_the_host_from_running() {
    let dir = tempfile::tempdir().unwrap();
    let mut watch = None;
    let (host, _writer) = launch_fixture("parent", dir.path(), |identity| {
        watch = Some(OwnerWatch::open(identity).unwrap());
        Err(io::Error::other("record rejected"))
    });
    assert!(matches!(host, Err(IdentityError::Io(err)) if err.to_string() == "record rejected"));
    wait_for_exit(&watch.unwrap());
    assert!(!dir.path().join("leaf.pid").exists());
}
