use super::*;
use crate::holder::windows as pipes;
use std::ffi::OsString;
use std::os::windows::io::{AsHandle, OwnedHandle};
use std::os::windows::process::ExitStatusExt;
use std::process::{Command, ExitStatus};
use std::sync::mpsc::{self as channel, Receiver, RecvTimeoutError, TryRecvError};
use thalamus_harness::owner_watch::OwnerWatch as ProcessWatch;
use thalamus_harness::process_identity::{
    windows_forward_pipe, windows_inheritable, windows_launch_environment, WindowsHelperChild,
    WindowsLaunch, WindowsOwnedChild, WindowsStdio,
};

#[derive(Serialize, Deserialize)]
struct KeeperSpec {
    owner: ProcessIdentity,
    program: PathBuf,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    env_clear: bool,
    cwd: Option<PathBuf>,
}

#[derive(Serialize, Deserialize)]
enum Notice {
    Host(ProcessIdentity),
    Started,
    Exited(u32),
}

#[derive(Serialize, Deserialize)]
enum Request {
    Prepare(KeeperSpec),
    Start,
}

/// The keeper's control streams are separate from the host's streams. In particular the
/// holder is the only process retaining a host stdin writer, so dropping it delivers EOF.
pub(super) struct OwnerWatch {
    keeper: WindowsHelperChild,
    input: Option<io::PipeWriter>,
    notices: Receiver<io::Result<Notice>>,
    pending_exit: Option<ExitStatus>,
    notices_closed: bool,
}

impl OwnerWatch {
    fn receive(&self) -> io::Result<Notice> {
        self.notices
            .recv_timeout(crate::holder::client::READY_WITHIN)
            .map_err(|error| io::Error::other(format!("waiting for the keeper: {error}")))?
    }

    pub(super) fn close_owner(&mut self) {
        drop(self.input.take());
    }

    pub(super) fn peek_exit(&mut self) -> io::Result<Option<ExitStatus>> {
        if self.pending_exit.is_some() {
            return Ok(self.pending_exit.take());
        }
        match self.notices.try_recv() {
            Ok(Ok(Notice::Exited(code))) => Ok(Some(ExitStatus::from_raw(code))),
            Ok(Ok(_)) => Err(io::Error::other("unexpected keeper notice")),
            Ok(Err(error)) => Err(error),
            Err(TryRecvError::Disconnected) => {
                self.notices_closed = true;
                Ok(None)
            }
            Err(TryRecvError::Empty) => Ok(None),
        }
    }

    pub(super) fn supervisor_exit(&mut self) -> io::Result<Option<ExitStatus>> {
        let exited = self.keeper.try_wait()?;
        if exited.is_some() && !self.notices_closed {
            // Let the reader deliver the final status before classifying a keeper exit as a
            // loss. Only the keeper owned the writer; on exit the reader will see EOF.
            self.pending_exit = self.peek_exit()?;
        }
        Ok(exited.filter(|_| self.notices_closed && self.pending_exit.is_none()))
    }
}

pub(super) fn launch_host(
    spec: &HolderSpec,
    writer: &RecordWriter,
    plugin: Option<(String, String)>,
) -> io::Result<LaunchedHost> {
    let (stdin, input) = pipes::input_pipe()?;
    let (output, stdout) = pipes::output_pipe()?;
    let (errors, stderr) = pipes::output_pipe()?;
    // Even non-RPC hosts receive a pipe. Closing its only writer before launch gives it
    // EOF and means every forwarded stdio argument is a pipe, not an arbitrary handle.
    let input = spec.rpc.then_some(input);
    let mut env = spec.env.clone();
    if let Some(head) = &spec.managed_head {
        env.insert(MANAGED_HEAD_VARIABLE.into(), head.clone());
    }
    let mut secrets = Vec::new();
    let mut token_handle = None;
    if let (Some(link), Some((url, token))) = (&spec.plugin_link, &plugin) {
        env.insert(link.url_variable.clone(), url.clone());
        secrets.push(token.clone());
        if !link.withhold_token {
            if let Some(variable) = &link.token_fd_variable {
                token_handle = Some((variable.clone(), pipes::token_pipe(token)?));
            } else {
                env.insert(link.token_variable.clone(), token.clone());
            }
        }
    }
    let password = spec.control.as_ref().map(|control| {
        use base64::Engine;
        let password = super::super::secret::random_hex(32);
        env.insert(control.password_variable.clone(), password.clone());
        secrets.push(password.clone());
        secrets.push(format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD
                .encode(format!("{}:{password}", control.username))
        ));
        password
    });

    let log = {
        let path = record::host_log_path(&spec.dir, &spec.host_id);
        let (file, kept) = record::open_launch_log(&path)?;
        if let Some(error) = kept {
            log_line!(
                "holder_host_log_not_rotated: {}: {error}; appending to it",
                path.display()
            );
        }
        HostLog::new(file, HOST_LOG_BYTES, secrets)
    };
    let copy = if let Some(own) = &spec.stderr {
        let file = record::open_private_log(&own.path)?;
        let limit = own.limit;
        std::thread::Builder::new()
            .name("holder-host-stderr".into())
            .spawn(move || copy_capped(errors, file, limit))?
    } else {
        log.follow(errors, "stderr", |_| {})?
    };
    let mut followers = vec![("stderr", Follower::Thread(copy))];

    let first = writer.snapshot();
    let mut command = Command::new(&first.pin);
    super::super::isolate_environment(&mut command);
    command
        .arg(thalamus_host_supervisor::SUPERVISOR_ARGUMENT)
        .arg(thalamus_host_supervisor::module_build_identity()?)
        .args([&stdin, &stdout, &stderr].map(pipes::handle_argument));
    let mut inherited = vec![stdin.as_handle(), stdout.as_handle(), stderr.as_handle()];
    if let Some((variable, handle)) = &token_handle {
        command.arg(variable).arg(pipes::handle_argument(handle));
        inherited.push(handle.as_handle());
    }
    let (keeper, (control_in, control_out)) =
        pipes::spawn_helper(&command, &io::stderr(), &inherited)?;
    drop((stdin, stdout, stderr, token_handle));

    let keeper_identity = keeper.identity().map_err(io::Error::other)?;
    if keeper_identity.uid != first.holder.identity.uid {
        return Err(io::Error::other("the keeper belongs to another user"));
    }
    let mut watch = OwnerWatch {
        keeper,
        input: Some(control_in),
        notices: read_lines(control_out)?,
        pending_exit: None,
        notices_closed: false,
    };
    overrides::pause("holder:before_keeper_record");
    writer.update(|record| {
        record.keeper = Some(KeeperEntry {
            identity: keeper_identity,
            protocol: super::super::KEEPER_PROTOCOL.into(),
        });
    })?;
    overrides::pause("holder:after_keeper_record");
    send(
        watch.input.as_mut().unwrap(),
        &Request::Prepare(KeeperSpec {
            owner: first.holder.identity,
            program: spec.program.clone(),
            args: spec.args.clone(),
            env,
            env_clear: spec.env_clear,
            cwd: spec.cwd.clone(),
        }),
    )?;
    let Notice::Host(host) = watch.receive()? else {
        return Err(io::Error::other("keeper did not announce its host"));
    };
    if host.uid != current_uid().map_err(io::Error::other)? || host.pid <= 4 {
        return Err(io::Error::other(
            "the keeper returned an unexpected host identity",
        ));
    }
    overrides::pause("holder:after_host_capture");
    writer.update(|record| {
        record.host = Some(HostEntry {
            identity: host,
            kind: spec.kind.clone(),
            launched_at_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .ok()
                .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok()),
        });
    })?;
    overrides::pause("holder:after_host_record");
    send(watch.input.as_mut().unwrap(), &Request::Start)?;
    if !matches!(watch.receive()?, Notice::Started) {
        return Err(io::Error::other("keeper did not start its host"));
    }
    let mut control = None;
    let rpc = if let Some(input) = input {
        Some((
            OwnedHandle::from(input).into(),
            OwnedHandle::from(output).into(),
        ))
    } else {
        let copy = if let (Some(spec), Some(password)) = (&spec.control, password) {
            // Windows ChildStdout requires a handle opened for asynchronous I/O.
            // Read the synchronous pipe on the host log's blocking thread instead.
            let (host, copy) = HostControl::follow(output, &log, &spec.username, &password)?;
            control = Some(host);
            copy
        } else {
            log.follow(output, "stdout", |_| {})?
        };
        followers.push(("stdout", Follower::Thread(copy)));
        None
    };
    Ok(LaunchedHost {
        watch,
        control,
        rpc,
        followers,
    })
}

fn read_lines<T: serde::de::DeserializeOwned + Send + 'static>(
    stream: impl io::Read + Send + 'static,
) -> io::Result<Receiver<io::Result<T>>> {
    let (send, receive) = channel::sync_channel(4);
    std::thread::Builder::new()
        .name("keeper-control".into())
        .spawn(move || {
            for line in io::BufReader::new(stream).lines() {
                let message =
                    line.and_then(|line| serde_json::from_str(&line).map_err(io::Error::other));
                let failed = message.is_err();
                if send.send(message).is_err() || failed {
                    break;
                }
            }
        })?;
    Ok(receive)
}

fn send(mut stream: impl Write, message: &impl Serialize) -> io::Result<()> {
    serde_json::to_writer(&mut stream, message).map_err(io::Error::other)?;
    stream.write_all(b"\n")?;
    stream.flush()
}

pub(crate) fn keeper_entry(args: std::env::ArgsOs) -> i32 {
    match run_keeper(args.skip(3)) {
        Ok(()) => 0,
        Err(error) => {
            log_line!("host_supervisor_failed: {error}");
            1
        }
    }
}

fn run_keeper(mut args: impl Iterator<Item = OsString>) -> io::Result<()> {
    let stdin = forward(args.next())?;
    let stdout = forward(args.next())?;
    let stderr = forward(args.next())?;
    let token = match args.next() {
        Some(variable) => Some((variable, forward(args.next())?)),
        None => None,
    };
    if args.next().is_some() {
        return Err(io::Error::other("unexpected keeper launch arguments"));
    }
    let input = std::fs::File::from(windows_inheritable(io::stdin().as_handle())?);
    // This writer must never reach the host: a holder waiting for the keeper's report
    // needs EOF as soon as the keeper leaves, even if the host has descendants.
    let mut output = io::stdout().lock();
    let requests = read_lines::<Request>(input)?;
    let request = requests.recv_timeout(crate::holder::client::READY_WITHIN);
    let spec = match request {
        Ok(Ok(Request::Prepare(spec))) => spec,
        Ok(Err(error)) => return Err(error),
        Err(RecvTimeoutError::Disconnected) => return Ok(()),
        _ => return Err(io::Error::other("keeper did not receive a launch spec")),
    };
    let owner = ProcessWatch::open(&spec.owner).map_err(io::Error::other)?;
    if owner.has_exited()? {
        return Ok(());
    }
    let program = std::fs::canonicalize(spec.program)?;
    let mut command = Command::new(&program);
    command.envs(spec.env);
    super::super::isolate_environment(&mut command);
    if let Some((variable, handle)) = &token {
        command.env(variable, pipes::handle_argument(handle));
    }
    let environment = windows_launch_environment(&command, spec.env_clear)?;
    let args: Vec<_> = spec.args.into_iter().map(OsString::from).collect();
    let inherited: Vec<_> = token.iter().map(|(_, handle)| handle.as_handle()).collect();
    let mut host = WindowsOwnedChild::spawn_recorded(
        WindowsLaunch {
            executable: &program,
            args: &args,
            environment: Some(&environment),
            working_dir: spec.cwd.as_deref(),
            stdio: WindowsStdio {
                stdin: stdin.as_handle(),
                stdout: stdout.as_handle(),
                stderr: stderr.as_handle(),
            },
            inherited_handles: &inherited,
        },
        |identity| {
            send(&mut output, &Notice::Host(identity.clone()))?;
            let start = requests.recv_timeout(crate::holder::client::READY_WITHIN);
            if !matches!(start, Ok(Ok(Request::Start))) || owner.has_exited()? {
                return Err(io::Error::other(
                    "holder did not release the suspended host",
                ));
            }
            Ok(())
        },
    )
    .map_err(io::Error::other)?;
    // The duplicates were for CreateProcess. The original inherited stdout/stderr
    // handles close with this keeper; only the holder follows those streams, and neither
    // keeper shutdown nor the exit notice waits for their EOF. No stdin writer came here.
    drop((stdin, stdout, stderr, token));
    send(&mut output, &Notice::Started)?;
    let status = loop {
        if let Some(status) = host.try_wait()? {
            break status;
        }
        if owner.has_exited()?
            || !matches!(
                requests.recv_timeout(WATCH_POLL),
                Err(RecvTimeoutError::Timeout)
            )
        {
            // The holder already closed host stdin for an orderly stop, or Windows closed
            // the holder's copy when it died. The keeper never holds a writer of its own.
            host.stop(|| {})?;
            break host.wait()?;
        }
    };
    // If the leader exited naturally, closing the job still ends any remaining children.
    drop(host);
    let code = status
        .code()
        .ok_or_else(|| io::Error::other("missing Windows exit status"))?;
    send(&mut output, &Notice::Exited(code as u32))
}

fn forward(arg: Option<OsString>) -> io::Result<OwnedHandle> {
    let value = arg
        .and_then(|arg| arg.to_str()?.parse().ok())
        .ok_or_else(|| io::Error::other("missing or invalid keeper pipe argument"))?;
    windows_forward_pipe(value)
}
