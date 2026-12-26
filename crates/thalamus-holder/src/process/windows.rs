use super::*;
use crate::windows as pipes;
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    token_pipe_fd3: bool,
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
            .recv_timeout(crate::client::READY_WITHIN)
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
    secret_env: &[&str],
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
    let mut token_handle = None;
    if let (Some(link), Some((url, token))) = (&spec.plugin_link, &plugin) {
        for (name, address) in link.addresses(url) {
            env.insert(name.to_owned(), address);
        }
        if !link.withhold_token {
            if let Some(variable) = &link.token_fd_variable {
                token_handle = Some((variable.clone(), pipes::token_pipe(token)?));
            } else {
                env.insert(link.token_variable.clone(), token.clone());
            }
        }
    }
    let password = spec.control.as_ref().map(|control| {
        let password = super::super::secret::random_hex(32);
        env.insert(control.password_variable.clone(), password.clone());
        password
    });
    let secrets = super::super::host_log::launch_masks(
        &spec.env,
        secret_env,
        plugin.as_ref().map(|(_, token)| token.as_str()),
        spec.control
            .as_ref()
            .zip(password.as_deref())
            .map(|(c, p)| (c.username.as_str(), p)),
    );

    let log = {
        let path = record::host_log_path(&spec.dir, &spec.host_id);
        let (file, kept) = record::open_launch_log(&path)?;
        if let Some(error) = kept {
            log_line!(
                "holder_host_log_not_rotated: {}: {error}; appending to it",
                path.display()
            );
        }
        HostLog::new(file, HOST_LOG_BYTES, secrets.clone())
    };
    let copy = if let Some(own) = &spec.stderr {
        let file = record::open_private_log(&own.path)?;
        HostLog::stderr(file, own.limit, secrets).follow(errors, "stderr", |_| {})?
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
            token_pipe_fd3: spec.kind == "pi",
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

pub fn keeper_entry(args: std::env::ArgsOs) -> i32 {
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
    let request = requests.recv_timeout(crate::client::READY_WITHIN);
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
        configure_token(&mut command, variable, handle, spec.token_pipe_fd3);
    }
    let environment = windows_launch_environment(&command, spec.env_clear)?;
    let args: Vec<_> = spec.args.into_iter().map(OsString::from).collect();
    let pipe = token.as_ref().map(|(_, handle)| handle.as_handle());
    let launch = WindowsLaunch {
        executable: &program,
        args: &args,
        environment: Some(&environment),
        working_dir: spec.cwd.as_deref(),
        stdio: WindowsStdio {
            stdin: stdin.as_handle(),
            stdout: stdout.as_handle(),
            stderr: stderr.as_handle(),
        },
        inherited_handles: pipe.as_slice(),
    };
    let record = |identity: &ProcessIdentity| {
        send(&mut output, &Notice::Host(identity.clone()))?;
        let start = requests.recv_timeout(crate::client::READY_WITHIN);
        if !matches!(start, Ok(Ok(Request::Start))) || owner.has_exited()? {
            return Err(io::Error::other(
                "holder did not release the suspended host",
            ));
        }
        Ok(())
    };
    let mut host = match pipe.filter(|_| spec.token_pipe_fd3) {
        Some(pipe) => WindowsOwnedChild::spawn_recorded_with_pipe_fd3(launch, pipe, record),
        None => WindowsOwnedChild::spawn_recorded(launch, record),
    }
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

fn configure_token(
    command: &mut Command,
    variable: &std::ffi::OsStr,
    handle: &OwnedHandle,
    fd: bool,
) {
    // Node's fs API reads C runtime descriptors; Bun's OpenCode plugin reads the Win32 HANDLE.
    if fd {
        command.env(variable, "3");
    } else {
        command.env(variable, pipes::handle_argument(handle));
    }
}

fn forward(arg: Option<OsString>) -> io::Result<OwnedHandle> {
    let value = arg
        .and_then(|arg| arg.to_str()?.parse().ok())
        .ok_or_else(|| io::Error::other("missing or invalid keeper pipe argument"))?;
    windows_forward_pipe(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opencode2_keeper_still_passes_the_raw_token_handle() {
        let token = pipes::token_pipe("fixture token").unwrap();
        let mut command = Command::new("opencode.exe");
        command.args(["serve", "--port", "0"]);
        configure_token(
            &mut command,
            "THALAMUS_BRIDGE_TOKEN_FD".as_ref(),
            &token,
            false,
        );
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            ["serve", "--port", "0"]
        );
        assert_eq!(
            windows_launch_environment(&command, true).unwrap(),
            vec![(
                "THALAMUS_BRIDGE_TOKEN_FD".into(),
                pipes::handle_argument(&token).into()
            )],
        );
    }
}
