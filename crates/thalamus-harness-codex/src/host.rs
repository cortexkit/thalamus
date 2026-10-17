//! Synchronous, deadline-bounded owner of one stdio app-server and its process group.
use crate::config::SealedConfig;
use crate::protocol::{self, Event, Id, Method, Reader};
use crate::Result;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use thalamus_harness::process_identity as identity;

pub struct Host {
    config: SealedConfig,
    owner: GroupOwner,
    stdin: Option<ChildStdin>,
    incoming: Receiver<Result<Value>>,
    reader: Option<JoinHandle<()>>,
    decoder: Reader<std::io::Empty>,
    events: VecDeque<Event>,
    audited: bool,
}

impl Host {
    /// Requires an absolute executable path and an explicitly created private config.
    /// No module calls this constructor by default.
    pub fn launch(binary: &Path, config: SealedConfig, timeout: Duration) -> Result<Self> {
        if !binary.is_absolute() {
            return Err("Codex binary must be absolute".into());
        }
        config.audit_files()?;
        let mut version_cmd = command(binary, &config);
        version_cmd.arg("--version");
        let mut version_owner = GroupOwner::spawn(&mut version_cmd)?;
        let version_stdout = version_owner
            .child
            .stdout
            .take()
            .ok_or("version stdout unavailable")?;
        let (tx, rx) = mpsc::channel();
        let version_reader = thread::spawn(move || {
            let mut text = String::new();
            let result = version_stdout
                .take(4096)
                .read_to_string(&mut text)
                .map(|_| text)
                .map_err(|e| e.to_string());
            let _ = tx.send(result);
        });
        let version = rx
            .recv_timeout(timeout)
            .map_err(|_| "Codex version deadline exceeded".to_string());
        version_owner.stop()?;
        version_reader
            .join()
            .map_err(|_| "version reader panicked")?;
        protocol::version_gate(&version??)?;
        protocol::Capabilities {
            experimental_api: true,
        }
        .validate()?;

        let mut cmd = command(binary, &config);
        cmd.args(["--strict-config", "app-server", "--listen", "stdio://"]);
        let mut owner = GroupOwner::spawn(&mut cmd)?;
        let stdin = owner.child.stdin.take().ok_or("Codex stdin unavailable")?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let fd = stdin.as_raw_fd();
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
            {
                return Err(std::io::Error::last_os_error().to_string());
            }
        }
        let stdout = owner
            .child
            .stdout
            .take()
            .ok_or("Codex stdout unavailable")?;
        let (tx, incoming) = mpsc::sync_channel(256);
        let reader = thread::spawn(move || {
            let mut input = BufReader::new(stdout);
            loop {
                let mut line = Vec::new();
                let read = input
                    .by_ref()
                    .take((protocol::MAX_LINE + 1) as u64)
                    .read_until(b'\n', &mut line);
                let frame = match read {
                    Ok(0) => Err("Codex RPC EOF".into()),
                    Ok(_) if line.len() > protocol::MAX_LINE => {
                        Err("RPC line exceeds profile limit".into())
                    }
                    Ok(_) => serde_json::from_slice(&line).map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                };
                let failed = frame.is_err();
                if tx.send(frame).is_err() || failed {
                    break;
                }
            }
        });
        let mut host = Self {
            config,
            owner,
            stdin: Some(stdin),
            incoming,
            reader: Some(reader),
            decoder: Reader::new(std::io::empty()),
            events: VecDeque::new(),
            audited: false,
        };
        let initialized =
            host.call_unchecked(Method::Initialize, protocol::initialize_params(), timeout)?;
        if initialized.get("codexHome").and_then(Value::as_str) != host.config.home().to_str() {
            return Err("app-server did not use the private CODEX_HOME".into());
        }
        host.write(
            &json!({"jsonrpc":"2.0","method":"initialized"}),
            Instant::now() + timeout,
        )?;
        host.audit(timeout)?;
        Ok(host)
    }

    pub fn identity(&self) -> &identity::ProcessIdentity {
        &self.owner.identity
    }
    pub fn workspace(&self) -> std::path::PathBuf {
        self.config.workspace()
    }
    pub fn active(&self) -> Option<(&str, &str)> {
        self.decoder.active()
    }

    fn audit(&mut self, timeout: Duration) -> Result<()> {
        self.audited = false;
        let config = self.call_unchecked(
            Method::ConfigRead,
            json!({"includeLayers":true,"cwd":self.config.workspace()}),
            timeout,
        )?;
        let skills = self.call_unchecked(
            Method::SkillsList,
            json!({"cwds":[self.config.workspace()],"forceReload":true}),
            timeout,
        )?;
        self.config.audit_effective(&config, &skills)?;
        self.audited = true;
        Ok(())
    }

    /// An RPC failure is not a delivery receipt. The caller owns retry policy.
    /// Errors close the group, because partial writes/timeouts have uncertain effects.
    pub fn call(&mut self, method: Method, params: Value, timeout: Duration) -> Result<Value> {
        let result = (|| {
            if !self.audited {
                return Err("effective layer audit has not passed".into());
            }
            self.audit(timeout)?;
            if method == Method::ThreadStart
                && (params["cwd"].as_str() != self.config.workspace().to_str()
                    || params["model"] != "gpt-5.4"
                    || params["modelProvider"] != "thalamus"
                    || params["baseInstructions"] != "Private offline harness session."
                    || params["approvalPolicy"] != "never"
                    || params["sandbox"] != "read-only")
            {
                return Err("thread/start attempted to change sealed launch pins".into());
            }
            let result = self.call_unchecked(method, params, timeout)?;
            if method == Method::ThreadStart {
                self.config.audit_instruction_sources(&result)?;
            }
            Ok(result)
        })();
        if result.is_err() {
            let _ = self.stop();
        }
        result
    }

    fn call_unchecked(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> Result<Value> {
        let request = self.decoder.request(method, params)?;
        let id: Id = serde_json::from_value(request["id"].clone()).map_err(|e| e.to_string())?;
        let deadline = Instant::now() + timeout;
        self.write(&request, deadline)?;
        loop {
            let event = self.receive(deadline)?;
            match event {
                Event::Reply {
                    id: reply, result, ..
                } if reply == id => return Ok(result),
                Event::Error {
                    id: reply,
                    code,
                    message,
                    ..
                } if reply == id => return Err(format!("Codex RPC {code}: {message}")),
                event => self.events.push_back(event),
            }
        }
    }

    pub fn next_event(&mut self, timeout: Duration) -> Result<Event> {
        if let Some(event) = self.events.pop_front() {
            return Ok(event);
        }
        let result = self.receive(Instant::now() + timeout);
        if result.is_err() {
            let _ = self.stop();
        }
        result
    }

    pub fn answer(&mut self, id: &Id, result: Value, timeout: Duration) -> Result<()> {
        let frame = self.decoder.reply_to_server(id, result)?;
        let result = self.write(&frame, Instant::now() + timeout);
        if result.is_err() {
            let _ = self.stop();
        }
        result
    }

    fn receive(&mut self, deadline: Instant) -> Result<Event> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        let frame = self
            .incoming
            .recv_timeout(timeout)
            .map_err(|e| format!("RPC reader: {e}"))??;
        self.decoder.decode(frame)
    }
    fn write(&mut self, value: &Value, deadline: Instant) -> Result<()> {
        let input = self.stdin.as_mut().ok_or("host is stopped")?;
        let mut bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
        bytes.push(b'\n');
        if bytes.len() > protocol::MAX_LINE {
            return Err("outgoing RPC exceeds profile limit".into());
        }
        let mut remaining = bytes.as_slice();
        while !remaining.is_empty() {
            if Instant::now() >= deadline {
                return Err("RPC write deadline exceeded".into());
            }
            match input.write(remaining) {
                Ok(0) => return Err("Codex stdin closed".into()),
                Ok(n) => remaining = &remaining[n..],
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2))
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(())
    }
    pub fn stop(&mut self) -> Result<()> {
        self.audited = false;
        self.stdin.take();
        let result = self.owner.stop();
        // Drain a full bounded inbox while the reader exits, otherwise a sender
        // blocked on a notification burst could deadlock joining the reader.
        if let Some(reader) = self.reader.take() {
            while !reader.is_finished() {
                let _ = self.incoming.recv_timeout(Duration::from_millis(10));
            }
            reader.join().map_err(|_| "RPC reader panicked")?;
        }
        result
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
fn command(binary: &Path, config: &SealedConfig) -> Command {
    let mut cmd = Command::new(binary);
    cmd.env_clear()
        .envs(config.environment())
        .current_dir(config.workspace())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    cmd
}

struct GroupOwner {
    child: Child,
    identity: identity::ProcessIdentity,
    stopped: bool,
}
impl GroupOwner {
    fn spawn(cmd: &mut Command) -> Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        #[cfg(not(unix))]
        {
            return Err("sealed launch requires Unix process groups".into());
        }
        let mut child = cmd.spawn().map_err(|e| e.to_string())?;
        let pid = child.id();
        let identity = match identity::read_identity(pid) {
            Ok(Some(id)) if id.pid == id.group && identity::current_uid().ok() == Some(id.uid) => {
                id
            }
            result => {
                // process_group(0) created a group numbered by this child's PID.
                // Even if the child exits before its kernel start stamp is read,
                // retaining the unreaped Child prevents reuse of that PID/group.
                // Kill the reserved group before wait releases the reservation.
                let _ = reserved_group_signal(pid, identity::KILL);
                let _ = child.wait();
                return Err(format!(
                    "could not capture private process identity: {result:?}"
                ));
            }
        };
        Ok(Self {
            child,
            identity,
            stopped: false,
        })
    }
    fn stop(&mut self) -> Result<()> {
        if self.stopped {
            return Ok(());
        }
        // Do not try_wait/wait before the final group signal. An unreaped leader
        // reserves its PID, so its group number cannot be reused after leader exit.
        // The shared check verifies a live leader's start stamp, group and user.
        // For an exited leader, retaining the unreaped Child prevents PID reuse.
        let checked =
            identity::signal_checked(&self.identity, identity::TERM).map_err(|e| e.to_string());
        let term = match checked {
            Ok(true) => Ok(()),
            Ok(false) => reserved_group_signal(self.identity.group, identity::TERM),
            Err(e) => Err(e),
        };
        thread::sleep(Duration::from_millis(50));
        let kill = reserved_group_signal(self.identity.group, identity::KILL);
        kill?;
        // wait reaps the child and releases its PID. A subsequent signal could
        // target an unrelated group if the kernel reused that number.
        self.stopped = true;
        self.child.wait().map_err(|e| e.to_string())?;
        term
    }
}
impl Drop for GroupOwner {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
fn reserved_group_signal(group: u32, signal: i32) -> Result<()> {
    if group == 0 || group > i32::MAX as u32 {
        return Err("invalid private group".into());
    }
    #[cfg(unix)]
    {
        if unsafe { libc::kill(-(group as i32), signal) } == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            return Ok(());
        }
        Err(error.to_string())
    }
    #[cfg(not(unix))]
    {
        let _ = signal;
        Err("process groups unsupported".into())
    }
}

#[cfg(test)]
mod tests;
