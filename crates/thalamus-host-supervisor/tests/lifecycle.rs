#![cfg(any(target_os = "linux", target_os = "macos"))]
use std::fs;
use std::io;
#[cfg(target_os = "linux")]
use std::os::fd::OwnedFd;
use std::os::fd::{AsRawFd, FromRawFd};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use thalamus_host_supervisor::{Environment, OwnerWatch, PreparedWatch};

#[path = "../../../tests/support/executable.rs"]
mod executable;
use executable::write_executable;

const BINARY: &str = env!("CARGO_BIN_EXE_ckdev-host-supervisor");
const ROLE: &str = "THALAMUS_TEST_SUPERVISOR_ROLE";
const READY: &str = "THALAMUS_TEST_SUPERVISOR_READY";

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        Self::at(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
    }

    fn at(timestamp: u128) -> Self {
        // Parallel tests can share both a PID and a clock tick. The counter makes
        // names unique without retrying directory creation or waiting for time.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let serial = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "host-supervisor-{}-{timestamp}-{serial}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn scratch_paths_are_unique_within_one_clock_tick() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let first = Scratch::at(stamp);
    let second = Scratch::at(stamp);
    assert_ne!(first.0, second.0);
}

struct Module(Child);
impl Drop for Module {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn host_command() -> Command {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "trap '' TERM; exec sleep 8"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}
fn launch(command: &mut Command) -> (OwnerWatch, u32) {
    let prepared = PreparedWatch::install(
        command,
        Path::new(BINARY),
        &thalamus_host_supervisor::fixture_build_identity(),
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let child = command.spawn().unwrap();
    let (mut watch, pid) = prepared.finish(child).unwrap();
    watch.start().unwrap();
    (watch, pid)
}

#[cfg(target_os = "linux")]
fn launch_check(child_file: &Path) -> (OwnerWatch, u32, u32) {
    let mut command = Command::new("/bin/sh");
    command.args(["-c", "trap 'exit 0' TERM; (trap '' TERM; exec sleep 120) & printf '%s\\n' \"$!\" > \"$1\"; wait", "check"])
        .arg(child_file).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    let prepared = PreparedWatch::install_private_group(
        &mut command,
        Path::new(BINARY),
        &thalamus_host_supervisor::fixture_build_identity(),
        Environment::Inherit,
    )
    .unwrap();
    let (mut watch, pid) = prepared.finish(command.spawn().unwrap()).unwrap();
    watch.start().unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let child = loop {
        if let Some(pid) = fs::read_to_string(child_file)
            .ok()
            .and_then(|text| text.trim().parse().ok())
        {
            break pid;
        }
        assert!(
            Instant::now() < deadline,
            "the check app never started its child"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(group_and_session(pid), (pid, pid));
    assert_eq!(group_and_session(child), (pid, pid));
    (watch, pid, child)
}

#[test]
#[cfg(target_os = "linux")]
fn completing_a_private_check_stops_its_app_and_children() {
    let scratch = Scratch::new();
    let (mut watch, app, child) = launch_check(&scratch.0.join("grandchild"));
    watch.close_owner();
    assert!(watch.wait_supervisor().unwrap().success());
    // A busy machine can take seconds to end a killed process. Left alone, the child lives for
    // two minutes, so a child that wasn't killed is still found.
    let deadline = Instant::now() + Duration::from_secs(30);
    while alive(child) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!alive(app), "check app survived its supervisor");
    let about = |file: &str| fs::read_to_string(format!("/proc/{child}/{file}"));
    assert!(
        !alive(child),
        "check app's child ignored TERM and was not killed before the reap: {:?} {:?} {:?}",
        about("status"),
        about("wchan"),
        about("cmdline"),
    );
}

#[test]
#[cfg(target_os = "linux")]
fn private_check_group_stops_when_the_module_dies() {
    let name = "private_check_group_stops_when_the_module_dies";
    if role(name) {
        let ready = PathBuf::from(std::env::var_os(READY).unwrap());
        let (watch, app, child) = launch_check(&ready.with_extension("grandchild"));
        publish(watch.supervisor_id(), app, child);
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let mut module = module(name, &ready, false);
    let processes = read_ready(&mut module, &ready);
    assert_eq!(processes.len(), 3);
    assert!(
        !stop_module(&mut module, &processes),
        "the private check group survived its owner"
    );
}
fn role(name: &str) -> bool {
    std::env::var(ROLE).ok().as_deref() == Some(name)
}
fn publish(supervisor: u32, host: u32, extra: u32) {
    fs::write(
        std::env::var_os(READY).unwrap(),
        format!("{supervisor} {host} {extra}\n"),
    )
    .unwrap();
    loop {
        std::thread::park();
    }
}
#[cfg(target_os = "linux")]
fn module(name: &str, ready: &Path, startup: bool) -> Module {
    let log = fs::File::create(ready.with_extension("log")).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", name, "--nocapture"])
        .env(ROLE, name)
        .env(READY, ready)
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    if startup {
        command
            .env("THALAMUS_TEST_STOP_BEFORE_SETUP", "1")
            .env("THALAMUS_TEST_STARTUP_RECORD", ready);
    }
    Module(command.spawn().unwrap())
}
fn read_ready(module: &mut Module, path: &Path) -> Vec<u32> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(text) = fs::read_to_string(path) {
            let numbers = text
                .split_whitespace()
                .map(|value| value.parse().unwrap())
                .collect::<Vec<u32>>();
            if numbers.len() >= 2 {
                return numbers;
            }
        }
        assert!(
            module.0.try_wait().unwrap().is_none(),
            "module fixture exited: {}",
            fs::read_to_string(path.with_extension("log")).unwrap_or_default()
        );
        assert!(
            Instant::now() < deadline,
            "module fixture never became ready"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}
fn alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|line| {
                line.rsplit_once(") ")
                    .map(|(_, tail)| !tail.starts_with('Z'))
            })
            .unwrap_or(false)
    }
    #[cfg(target_os = "macos")]
    {
        bsd_info(pid).is_some_and(|info| info.pbi_status != libc::SZOMB)
    }
}

#[cfg(target_os = "macos")]
fn bsd_info(pid: u32) -> Option<libc::proc_bsdinfo> {
    if pid > i32::MAX as u32 {
        return None;
    }
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info);
    let count = unsafe {
        libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size as i32,
        )
    };
    (count as usize == size && info.pbi_pid == pid).then_some(info)
}

fn stopped(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .is_some_and(|stat| stat.rsplit_once(") ").unwrap().1.starts_with('T'))
    }
    #[cfg(target_os = "macos")]
    {
        bsd_info(pid).is_some_and(|info| info.pbi_status == libc::SSTOP)
    }
}

#[cfg(target_os = "linux")]
fn stop_module(module: &mut Module, processes: &[u32]) -> bool {
    module.0.kill().unwrap();
    module.0.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while processes.iter().any(|pid| alive(*pid)) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let survived = processes.iter().any(|pid| alive(*pid));
    // The stopped-startup fixture has a test-only cleanup alarm, so a deliberately
    // removed owner watch still exits without signalling someone else's child.
    let cleanup = Instant::now() + Duration::from_secs(10);
    while processes.iter().any(|pid| alive(*pid)) && Instant::now() < cleanup {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        processes.iter().all(|pid| !alive(*pid)),
        "bounded fixture did not clean up"
    );
    survived
}

#[test]
#[cfg(target_os = "linux")]
fn high_numbered_cloexec_descriptor_does_not_reach_supervisor_or_host() {
    let name = "high_numbered_cloexec_descriptor_does_not_reach_supervisor_or_host";
    if role(name) {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let high = unsafe { libc::fcntl(listener.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 512) };
        assert_eq!(high, 512);
        let _high = unsafe { OwnedFd::from_raw_fd(high) };
        let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
            0
        );
        limit.rlim_cur = 256;
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
        let (watch, pid) = launch(&mut host_command());
        publish(watch.supervisor_id(), pid, high as u32);
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let mut module = module(name, &ready, false);
    let ids = read_ready(&mut module, &ready);
    let leaked = ids[..2]
        .iter()
        .any(|pid| fs::read_link(format!("/proc/{pid}/fd/{}", ids[2])).is_ok());
    let image = fs::read_link(format!("/proc/{}/exe", ids[0])).unwrap();
    let survived = stop_module(&mut module, &ids[..2]);
    assert_eq!(
        image,
        fs::canonicalize(BINARY).unwrap(),
        "supervisor never exec'd its fresh image"
    );
    assert!(
        !leaked,
        "high-numbered CLOEXEC descriptor reached supervisor or host"
    );
    assert!(!survived, "owner death left a host alive");
}

#[test]
#[cfg(target_os = "linux")]
fn owner_death_during_startup_before_exec_stops_everything() {
    let name = "owner_death_during_startup_before_exec_stops_everything";
    if role(name) {
        let _ = launch(&mut host_command());
        panic!("stopped child unexpectedly completed startup");
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let mut module = module(name, &ready, true);
    let ids = read_ready(&mut module, &ready);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let stat = fs::read_to_string(format!("/proc/{}/stat", ids[1])).unwrap();
        if stat.rsplit_once(") ").unwrap().1.starts_with('T') {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "child never stopped before its setup report"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_ne!(unsafe { libc::getpgid(ids[1] as i32) }, ids[1] as i32);
    let survived = stop_module(&mut module, &ids[..2]);
    assert!(
        !survived,
        "owner death during startup was not observed before exec"
    );
}

/// `/proc/<pid>/stat`'s process group and session.
#[cfg(target_os = "linux")]
fn group_and_session(pid: u32) -> (u32, u32) {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields = stat
        .rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .map(|field| field.parse().unwrap_or(0))
        .collect::<Vec<u32>>();
    (fields[2], fields[3])
}

/// The device and inode of every file `pid` holds open, with the descriptor that holds it.
#[cfg(target_os = "linux")]
fn open_files(pid: u32) -> Vec<(String, (u64, u64))> {
    use std::os::unix::fs::MetadataExt;
    fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .flatten()
        .filter_map(|entry| {
            let metadata = fs::metadata(entry.path()).ok()?;
            let link = fs::read_link(entry.path()).ok()?;
            Some((
                format!("{} -> {}", entry.path().display(), link.display()),
                (metadata.dev(), metadata.ino()),
            ))
        })
        .collect()
}

/// Nothing a launch starts may leave the module's containment or keep its standard streams. The
/// host's command leaves stdin, stdout and stderr inherited, the case where the module's own
/// streams would otherwise pass straight through. The stand-in module leads its own session, as
/// a daemon-launched module does, so the group and session compared are the module's alone.
#[test]
#[cfg(target_os = "linux")]
fn supervisor_and_host_stay_in_the_module_group_and_hold_no_module_stdio() {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::process::CommandExt;
    let name = "supervisor_and_host_stay_in_the_module_group_and_hold_no_module_stdio";
    if role(name) {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "trap '' TERM; exec sleep 8"]);
        let (watch, pid) = launch(&mut command);
        publish(watch.supervisor_id(), pid, 0);
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let log = fs::File::create(ready.with_extension("log")).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", name, "--nocapture"])
        .env(ROLE, name)
        .env(READY, &ready)
        .stdin(Stdio::piped())
        .stdout(log.try_clone().unwrap())
        .stderr(log.try_clone().unwrap());
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut module = Module(command.spawn().unwrap());
    let owner = module.0.id();
    let input = module.0.stdin.as_ref().unwrap().as_raw_fd();
    let input = fs::metadata(format!("/proc/self/fd/{input}")).unwrap();
    let log = log.metadata().unwrap();
    let streams = [(input.dev(), input.ino()), (log.dev(), log.ino())];
    let ids = read_ready(&mut module, &ready);
    let topology = ids[..2]
        .iter()
        .map(|pid| (*pid, group_and_session(*pid)))
        .collect::<Vec<_>>();
    let held = ids[..2]
        .iter()
        .flat_map(|pid| open_files(*pid))
        .filter(|(_, file)| streams.contains(file))
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    // The control: the stand-in itself holds those streams, so the check above can see them.
    let control = open_files(owner)
        .into_iter()
        .filter(|(_, file)| streams.contains(file))
        .count();
    let survived = stop_module(&mut module, &ids[..2]);
    assert_eq!(
        topology,
        [(ids[0], (owner, owner)), (ids[1], (owner, owner))],
        "supervisor or host left the module's process group or session"
    );
    assert!(
        control >= 3,
        "the stand-in module's own streams were not found"
    );
    assert!(
        held.is_empty(),
        "supervisor or host kept the module's standard streams: {held:?}"
    );
    assert!(!survived, "owner death left a host alive");
}

fn held_foreign_fork(gate: i32) -> u32 {
    std::thread::spawn(move || {
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            // Only signal-safe calls run in the forked copy of the module.
            unsafe {
                libc::signal(libc::SIGALRM, libc::SIG_DFL);
                libc::alarm(8);
                let mut byte = 0u8;
                while libc::read(gate, (&mut byte as *mut u8).cast(), 1) < 0 {
                    #[cfg(target_os = "linux")]
                    let error = *libc::__errno_location();
                    #[cfg(target_os = "macos")]
                    let error = *libc::__error();
                    if error != libc::EINTR {
                        break;
                    }
                }
                libc::_exit(0);
            }
        }
        pid as u32
    })
    .join()
    .unwrap()
}

fn foreign_fork_owner_death(name: &str, during_install: bool, before_registration: bool) {
    use std::os::unix::net::UnixStream;
    use std::os::unix::process::CommandExt;
    use thalamus_host_supervisor::test_support::{owner_event_at, OWNER_TRACE};
    const GATE: &str = "THALAMUS_TEST_FOREIGN_FORK_GATE";
    if role(name) {
        let gate: i32 = std::env::var(GATE).unwrap().parse().unwrap();
        assert_eq!(
            unsafe { libc::fcntl(gate, libc::F_SETFD, libc::FD_CLOEXEC) },
            0
        );
        let mut command = host_command();
        let registration_gate = std::env::var("THALAMUS_TEST_OWNER_WATCH_GATE")
            .ok()
            .map(|fd| fd.parse::<i32>().unwrap());
        if let Some(fd) = registration_gate {
            unsafe {
                command.pre_exec(move || {
                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        let prepared = PreparedWatch::install(
            &mut command,
            Path::new(BINARY),
            &thalamus_host_supervisor::fixture_build_identity(),
            &registration_gate.into_iter().collect::<Vec<_>>(),
            Environment::Inherit,
        )
        .unwrap();
        let before = during_install.then(|| held_foreign_fork(gate));
        let child = command.spawn().unwrap();
        if before_registration {
            fs::write(
                std::env::var_os(READY).unwrap(),
                format!("{} 0 {}", child.id(), before.unwrap()),
            )
            .unwrap();
        }
        let (mut watch, host) = prepared.finish(child).unwrap();
        // Keep a duplicate of the startup socket so the foreign fork made below
        // inherits it. That models a socket copy leaked into an unrelated process;
        // the test checks owner death is still detected after the module and the
        // supervisor have closed their own copies.
        let retained = watch.startup_copy_for_test().unwrap();
        watch.start().unwrap();
        let foreign = before.unwrap_or_else(|| held_foreign_fork(gate));
        drop(retained);
        publish(watch.supervisor_id(), host, foreign);
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let trace = scratch.0.join("timeline");
    let (gate_read, gate_write) = UnixStream::pair().unwrap();
    let gate = gate_read.as_raw_fd();
    let (registration_read, registration_write) = UnixStream::pair().unwrap();
    let registration_gate = registration_read.as_raw_fd();
    let registration_ready = scratch.0.join("before-registration");
    let startup_record = scratch.0.join("host-created");
    let log = fs::File::create(ready.with_extension("log")).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", name, "--nocapture"])
        .env(ROLE, name)
        .env(READY, &ready)
        .env(GATE, gate.to_string())
        .env(OWNER_TRACE, &trace)
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    if before_registration {
        command
            .env("THALAMUS_TEST_BEFORE_OWNER_WATCH", &registration_ready)
            .env(
                "THALAMUS_TEST_OWNER_WATCH_GATE",
                registration_gate.to_string(),
            )
            .env("THALAMUS_TEST_STARTUP_RECORD", &startup_record);
    }
    unsafe {
        command.pre_exec(move || {
            if libc::fcntl(gate, libc::F_SETFD, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            if before_registration && libc::fcntl(registration_gate, libc::F_SETFD, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut owner = Module(command.spawn().unwrap());
    drop(gate_read);
    drop(registration_read);
    let ids = read_ready(&mut owner, &ready);
    if before_registration {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !registration_ready.exists() {
            assert!(
                Instant::now() < deadline,
                "supervisor did not reach registration gate"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    assert!(alive(ids[0]), "supervisor exited before owner death");
    assert!(
        ids[1] == 0 || alive(ids[1]),
        "host exited before owner death"
    );
    assert!(alive(ids[2]), "foreign child exited before owner death");
    owner_event_at(&trace, &format!("SIGKILL owner={}", owner.0.id()));
    owner.0.kill().unwrap();
    if before_registration {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe {
                libc::waitid(
                    libc::P_PID,
                    owner.0.id(),
                    &mut info,
                    libc::WEXITED | libc::WNOWAIT,
                )
            },
            0
        );
        owner_event_at(&trace, "owner exited but remains unreaped");
    } else {
        owner.0.wait().unwrap();
        owner_event_at(&trace, "owner reaped");
    }
    // When the module dies before the supervisor registers its death watch, the
    // registration can still succeed on the dead but unreaped module (a pidfd on
    // Linux, a kqueue watch on macOS). The supervisor's getppid() check, not a
    // registration error, must stop it starting a host; releasing the
    // registration gate here lets that check run.
    drop(registration_write);
    let deadline = Instant::now() + Duration::from_secs(2);
    while ids[..2].iter().any(|pid| alive(*pid)) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let survived = ids[..2].iter().any(|pid| alive(*pid));
    let held = alive(ids[2]);
    let forked_after_death = before_registration && startup_record.exists();
    owner_event_at(
        &trace,
        &format!("deadline survived={survived} foreign-held={held}"),
    );
    // The outer test, not the killed module, controls this child's release.
    drop(gate_write);
    owner_event_at(&trace, "foreign fork released");
    // A busy computer can take long to run the released child.
    let cleanup = Instant::now() + Duration::from_secs(60);
    while ids.iter().any(|pid| alive(*pid)) && Instant::now() < cleanup {
        std::thread::sleep(Duration::from_millis(5));
    }
    owner.0.wait().unwrap();
    if survived || !held || forked_after_death {
        eprintln!(
            "foreign-fork timeline:\n{}",
            fs::read_to_string(&trace).unwrap_or_default()
        );
    }
    assert!(
        ids.iter().all(|pid| !alive(*pid)),
        "bounded fixture did not clean up"
    );
    assert!(held, "foreign child was not held through the death check");
    assert!(
        !forked_after_death,
        "host forked after its module died before registration"
    );
    assert!(
        !survived,
        "foreign fork retained another host's owner endpoint"
    );
}

#[test]
fn concurrent_fork_during_watch_install_cannot_delay_owner_death() {
    foreign_fork_owner_death(
        "concurrent_fork_during_watch_install_cannot_delay_owner_death",
        true,
        false,
    );
}

#[test]
fn later_fork_cannot_delay_an_existing_hosts_owner_death() {
    foreign_fork_owner_death(
        "later_fork_cannot_delay_an_existing_hosts_owner_death",
        false,
        false,
    );
}

#[test]
fn module_death_before_watch_registration_never_forks_a_host() {
    foreign_fork_owner_death(
        "module_death_before_watch_registration_never_forks_a_host",
        true,
        true,
    );
}

#[test]
fn startup_socket_is_closed_on_both_sides_before_running() {
    use std::io::Read;
    let mut command = host_command();
    let prepared = PreparedWatch::install(
        &mut command,
        Path::new(BINARY),
        &thalamus_host_supervisor::fixture_build_identity(),
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let (mut watch, _) = prepared.finish(command.spawn().unwrap()).unwrap();
    let mut retained = watch.startup_copy_for_test().unwrap();
    watch.start().unwrap();
    assert!(
        watch.startup_copy_for_test().is_err(),
        "module kept the startup socket open"
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .expect("startup peer did not close within two seconds");
        let mut ready = libc::pollfd {
            fd: retained.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let result = unsafe { libc::poll(&mut ready, 1, remaining.as_millis().max(1) as i32) };
        if result < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            panic!("poll retained startup socket: {error}");
        }
        assert!(result > 0, "startup peer did not close within two seconds");
        break;
    }
    assert_eq!(
        retained.read(&mut [0u8; 1]).unwrap(),
        0,
        "supervisor kept the startup socket open"
    );
    assert!(
        watch.peek_exit().unwrap().is_none(),
        "startup EOF stopped a live owner's host"
    );
    watch.close_owner();
    watch.wait_supervisor().unwrap();
}

/// A keeper's holder dies: the kernel's parent-death signal, which the keeper asked for, stops
/// the host by itself. The keeper here leaves its PID watch on the holder unread, so the
/// signal is the only thing that can end the host: without it the host outlives its holder.
#[test]
#[cfg(target_os = "linux")]
fn a_keeper_stops_its_host_on_the_parent_death_signal_alone() {
    let name = "a_keeper_stops_its_host_on_the_parent_death_signal_alone";
    if role(name) {
        std::env::set_var("THALAMUS_TEST_KEEPER_PARENT_SIGNAL_ONLY", "1");
        let mut command = host_command();
        let prepared = PreparedWatch::install_with(
            &mut command,
            Path::new(BINARY),
            &thalamus_host_supervisor::fixture_build_identity(),
            &[],
            Environment::Inherit,
            &thalamus_host_supervisor::WatchOptions {
                stop_report: None,
                keeper: true,
            },
        )
        .unwrap();
        let mut watch = prepared.finish_keeper(command.spawn().unwrap()).unwrap();
        let host = watch.fork_host().unwrap();
        watch.start().unwrap();
        publish(watch.supervisor_id(), host, 0);
    }
    let scratch = Scratch::new();
    let ready = scratch.0.join("ready");
    let mut module = module(name, &ready, false);
    let ids = read_ready(&mut module, &ready);
    let survived = stop_module(&mut module, &ids[..2]);
    assert!(!survived, "the keeper's host outlived its holder");
}

/// The startup socket closing before START, with the module alive and no STOP sent, stops
/// the waiting host: a module that lost its end mid-launch never lets a host it can no
/// longer command run. The supervisor's startup-EOF stop alone makes that happen here.
#[test]
fn startup_eof_before_start_stops_the_waiting_host() {
    let mut command = host_command();
    let prepared = PreparedWatch::install(
        &mut command,
        Path::new(BINARY),
        &thalamus_host_supervisor::fixture_build_identity(),
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let (mut watch, host) = prepared.finish(command.spawn().unwrap()).unwrap();
    assert!(alive(host), "the waiting host isn't there");
    watch.close_startup_only_for_test();
    let deadline = Instant::now() + Duration::from_secs(5);
    while watch.peek_exit().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "startup EOF left the waiting host running"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    watch.wait_supervisor().unwrap();
    assert!(!alive(host), "the host outlived its supervisor's stop");
}

fn signal_ack(signal: i32) {
    let (mut watch, _) = launch(&mut host_command());
    assert!(
        watch.signal(signal).unwrap(),
        "live group signal ACK changed"
    );
    let _ = watch.signal(libc::SIGKILL).unwrap();
    watch.exit_notice().wait().unwrap();
    assert!(watch.try_reap().unwrap().is_some());
    assert!(
        !watch.signal(signal).unwrap(),
        "reaped group signal ACK changed"
    );
}

#[test]
fn term_ack_preserves_live_and_reaped_results() {
    signal_ack(libc::SIGTERM);
}
#[test]
fn kill_ack_preserves_live_and_reaped_results() {
    signal_ack(libc::SIGKILL);
}
#[test]
fn stop_ack_preserves_live_and_reaped_results() {
    signal_ack(libc::SIGSTOP);
}

#[test]
fn unsupported_signal_is_refused_by_name() {
    let (mut watch, _) = launch(&mut host_command());
    for signal in [libc::SIGINT, libc::SIGUSR1, 0, -1, i32::MAX] {
        let error = watch.signal(signal).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "host_supervisor_unsupported_signal");
    }
    watch.close_owner();
    watch.wait_supervisor().unwrap();
}

#[test]
fn reply_socket_bytes_cannot_command_a_running_host() {
    use std::io::Write;
    use std::os::fd::IntoRawFd;
    use std::os::unix::net::UnixStream;
    let scratch = Scratch::new();
    let trace = scratch.0.join("socket-command-trace");
    // The host is `sleep` itself, not the shell `host_command` starts: that shell execs
    // `sleep` after the supervisor has acknowledged the host's exec, and macOS can drop
    // a SIGSTOP that lands while its target is still inside execve, leaving the host
    // running though the STOP below was delivered.
    let mut command = Command::new("/bin/sleep");
    command
        .arg("8")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command.env(thalamus_host_supervisor::test_support::OWNER_TRACE, &trace);
    let (mut watch, pid) = launch(&mut command);
    let fd = watch.exit_notice().registration_fd().unwrap();
    let mut retained = unsafe { UnixStream::from_raw_fd(fd.into_raw_fd()) };
    retained.write_all(&libc::SIGKILL.to_ne_bytes()).unwrap();
    // Wait for the supervisor's SIGSTOP reply after the bytes were queued. A
    // host killed by those bytes cannot reach the stopped state checked below.
    assert!(watch.signal(libc::SIGSTOP).unwrap());
    let deadline = Instant::now() + Duration::from_secs(2);
    let stopped = loop {
        if stopped(pid) {
            break true;
        }
        if !alive(pid) || Instant::now() >= deadline {
            break false;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    if !stopped || std::env::var_os("THALAMUS_TEST_OWNER_TRACE_ALL").is_some() {
        eprintln!(
            "host state before cleanup: pid={pid} alive={} stopped={}",
            alive(pid),
            self::stopped(pid)
        );
        #[cfg(target_os = "macos")]
        {
            eprintln!(
                "proc_bsdinfo: {:?}",
                bsd_info(pid).map(|info| (
                    info.pbi_pid,
                    info.pbi_status,
                    info.pbi_flags,
                    info.pbi_pgid,
                    info.pbi_ppid
                ))
            );
            let mut raw: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let size = std::mem::size_of_val(&raw);
            let count = unsafe {
                libc::proc_pidinfo(
                    pid as i32,
                    libc::PROC_PIDTBSDINFO,
                    0,
                    (&mut raw as *mut libc::proc_bsdinfo).cast(),
                    size as i32,
                )
            };
            eprintln!("raw proc_pidinfo count={count} expected={size} pid={} status={} pgid={} flags={} errno={:?} SSTOP={}", raw.pbi_pid, raw.pbi_status, raw.pbi_pgid, raw.pbi_flags, (count <= 0).then(io::Error::last_os_error), libc::SSTOP);
            let status = Command::new("/bin/ps")
                .args([
                    "-o",
                    "pid=,ppid=,pgid=,stat=,command=",
                    "-p",
                    &pid.to_string(),
                ])
                .output();
            match status {
                Ok(output) => eprintln!(
                    "ps status={} stdout={} stderr={}",
                    output.status,
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                ),
                Err(error) => eprintln!("ps diagnostic failed: {error}"),
            }
        }
        eprintln!(
            "supervisor command trace:\n{}",
            fs::read_to_string(&trace).unwrap_or_default()
        );
    }
    let _ = watch.signal(libc::SIGKILL);
    watch.exit_notice().wait().unwrap();
    watch.try_reap().unwrap();
    assert!(
        stopped,
        "socket bytes commanded the host instead of the authorized STOP signal"
    );
}

#[test]
fn unavailable_kernel_owner_watch_refuses_launch_by_name() {
    let mut command = host_command();
    command.env("THALAMUS_TEST_OWNER_WATCH_UNAVAILABLE", "1");
    let prepared = PreparedWatch::install(
        &mut command,
        Path::new(BINARY),
        &thalamus_host_supervisor::fixture_build_identity(),
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let mut supervisor = command.spawn().unwrap();
    assert!(!supervisor.wait().unwrap().success());
    let error = prepared.finish(supervisor).unwrap_err();
    assert!(error.to_string().contains("host_supervisor_startup_failed"));
    assert!(thalamus_host_supervisor::startup_failure(&error)
        .unwrap()
        .detail
        .contains("host_supervisor_owner_watch_unavailable"));
}

#[test]
fn reap_requires_supervisor_cleanup_completion() {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "exit 23"])
        .env("THALAMUS_TEST_EXIT_BEFORE_GROUP_CLEANUP", "1");
    let (mut watch, _) = launch(&mut command);
    assert_eq!(watch.exit_notice().wait().unwrap().code(), Some(23));
    let error = watch.try_reap().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    assert_eq!(error.to_string(), "host_supervisor_exited_before_ack");
    assert_eq!(watch.wait_supervisor().unwrap().code(), Some(73));
}

#[test]
fn exit_before_exec_ack_is_classified_from_setup() {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "exit 23"])
        .env("THALAMUS_TEST_EXIT_BEFORE_EXEC_ACK", "1");
    let (mut watch, _) = launch(&mut command);
    assert_eq!(watch.exit_notice().wait().unwrap().code(), Some(23));
    assert!(watch.try_reap().unwrap().is_some());

    let mut command = Command::new("/no/such/host");
    command.env("THALAMUS_TEST_EXIT_BEFORE_EXEC_ACK", "1");
    let prepared = PreparedWatch::install(
        &mut command,
        Path::new(BINARY),
        &thalamus_host_supervisor::fixture_build_identity(),
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let (mut watch, _) = prepared.finish(command.spawn().unwrap()).unwrap();
    assert_eq!(
        watch.start().unwrap_err().raw_os_error(),
        Some(libc::ENOENT)
    );
    let failure = watch.exit_notice().diagnostic().unwrap().unwrap();
    assert_eq!(failure.operation, "Command::exec (host child)");
    assert_eq!(failure.errno, libc::ENOENT);
}

#[cfg(target_os = "linux")]
fn idle_counters(pid: u32) -> (u64, u64) {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let switches = status
        .lines()
        .find_map(|line| line.strip_prefix("voluntary_ctxt_switches:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let values = stat
        .rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    let ticks = values[11].parse::<u64>().unwrap() + values[12].parse::<u64>().unwrap();
    (switches, ticks)
}

#[test]
#[cfg(target_os = "linux")]
fn supervisor_has_no_idle_wakeups() {
    let (mut watch, pid) = launch(&mut host_command());
    let supervisor = watch.supervisor_id();
    let notice = watch.exit_notice();
    let waiter = std::thread::spawn(move || notice.wait().unwrap());
    std::thread::sleep(Duration::from_millis(100));
    let before = idle_counters(supervisor);
    std::thread::sleep(Duration::from_millis(550));
    let after = idle_counters(supervisor);
    watch.close_owner();
    watch.wait_supervisor().unwrap();
    waiter.join().unwrap();
    assert!(!alive(pid));
    assert_eq!(
        before, after,
        "idle supervisor woke without an owner request or child event"
    );
}

#[test]
fn spontaneous_exit_wakes_a_blocked_waiter_and_preserves_status() -> io::Result<()> {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "sleep 0.05; exit 23"])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let (mut watch, _) = launch(&mut command);
    assert_eq!(watch.exit_notice().wait()?.code(), Some(23));
    assert_eq!(watch.try_reap()?.unwrap().code(), Some(23));
    Ok(())
}

#[test]
fn supervisor_early_exit_is_startup_failure_with_status() {
    use std::os::unix::process::ExitStatusExt;
    for (body, code, signal, diagnostic) in [
        ("exit 23", Some(23), None, "exit status: 23"),
        ("exit 2", Some(2), None, "exit status: 2"),
        ("exit 0", Some(0), None, "exit status: 0"),
        ("kill -KILL $$", None, Some(libc::SIGKILL), "signal: 9"),
    ] {
        let scratch = Scratch::new();
        let executable = scratch.0.join("ckdev-early-supervisor");
        let script = format!("#!/bin/sh\n{body}\n");
        write_executable(&executable, script.as_bytes()).unwrap();
        let marker = scratch.0.join("host-started");
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", "printf started > \"$1\"", "host"])
            .arg(&marker)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let prepared = PreparedWatch::install(
            &mut command,
            &executable,
            &thalamus_host_supervisor::fixture_build_identity(),
            &[],
            Environment::Inherit,
        )
        .unwrap();
        let supervisor = command.spawn().unwrap();
        let error = prepared.finish(supervisor).unwrap_err();
        assert!(
            !thalamus_host_supervisor::is_version_skew(&error),
            "early supervisor exit was mislabeled as deploy skew: {error}"
        );
        let failure = thalamus_host_supervisor::startup_failure(&error)
            .expect("early exit lost its startup-failure type");
        let status = failure.status.expect("early exit lost its exit status");
        assert_eq!(status.code(), code);
        assert_eq!(status.signal(), signal);
        assert!(
            error.to_string().contains("host_supervisor_startup_failed")
                && error.to_string().contains(diagnostic),
            "{error}"
        );
        assert!(
            !marker.exists(),
            "early supervisor unexpectedly started a host"
        );
    }
}

#[test]
#[cfg(target_os = "linux")]
fn linux_reexec_uses_the_running_image_after_atomic_replacement() {
    let scratch = Scratch::new();
    let installed = scratch.0.join("owner");
    write_executable(&installed, fs::File::open(BINARY).unwrap()).unwrap();
    let ready = scratch.0.join("ready");
    let trigger = scratch.0.join("go");
    let marker = scratch.0.join("host-started");
    let mut owner = Module(
        Command::new(&installed)
            .arg("--test-reexec-after-deploy")
            .args([&ready, &trigger, &marker])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready.exists() {
        assert!(
            owner.0.try_wait().unwrap().is_none(),
            "owner exited before deploy"
        );
        assert!(Instant::now() < deadline, "owner did not become ready");
        std::thread::sleep(Duration::from_millis(5));
    }
    let replacement = scratch.0.join("replacement");
    write_executable(&replacement, fs::File::open("/bin/false").unwrap()).unwrap();
    fs::rename(replacement, installed).unwrap();
    let running_image = fs::read_link(format!("/proc/{}/exe", owner.0.id())).unwrap();
    assert!(running_image
        .as_os_str()
        .as_encoded_bytes()
        .ends_with(b" (deleted)"));
    fs::write(trigger, "go").unwrap();
    let status = owner.0.wait().unwrap();
    let mut stderr = String::new();
    use std::io::Read;
    owner
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        status.success(),
        "re-exec after replacement failed: {stderr}"
    );
    assert_eq!(fs::read_to_string(marker).unwrap(), "started");
}
