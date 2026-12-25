//! An OpenCode server of this module's own for one task, such as a conversion or the
//! unattended logins. It serves nobody else and ends with its task.
//!
//! It listens on a loopback port of its choice and takes a password made here. It is this
//! module's own child under the same supervisor (on Windows the same Job Object) as every
//! host, so it also ends when the module dies. Its output is read only for the port it
//! announces and is never kept: a plugin can print credentials.

use super::{identity, random_token, serve_arguments, HostError, PASSWORD_VARIABLE};
use crate::http::{Http, ServerEndpoint};
use identity::HostEnvironment;

use std::{
    io::{self, PipeWriter, Read},
    process::{Command, ExitStatus},
    sync::{Arc, OnceLock},
    time::Duration,
};

/// How long the server gets to end by itself.
pub(super) const STOP_GRACE: Duration = Duration::from_secs(5);
/// How much of the output may come before the announced port.
const ANNOUNCED_WITHIN: usize = 1024 * 1024;

pub(super) struct PrivateServer {
    /// `None` once it has been stopped.
    child: Option<Child>,
    port: Arc<OnceLock<u16>>,
    password: String,
}

impl PrivateServer {
    /// Start `command`, which names the program, its folder and its environment. The
    /// server's arguments, password and streams are added here. `environment` says whether
    /// the command's own environment was cleared.
    pub(super) fn start(
        mut command: Command,
        environment: HostEnvironment,
    ) -> Result<Self, HostError> {
        let password = random_token();
        command
            .args(serve_arguments(0))
            .env(PASSWORD_VARIABLE, &password);
        let (output, writer) = io::pipe()?;
        let port = Arc::new(OnceLock::new());
        let found = port.clone();
        // Ends when nothing holds the server's end of the pipe any more. Until then it keeps
        // reading, because a full pipe would stop the server.
        std::thread::Builder::new()
            .name("opencode-private-output".into())
            .spawn(move || read_port(output, &found))?;
        Ok(Self {
            child: Some(Child::spawn(command, environment, writer)?),
            port,
            password,
        })
    }

    /// Once the server has said which port it listens on.
    pub(super) fn client(&self) -> Option<Http> {
        Http::new(ServerEndpoint {
            base_url: format!("http://127.0.0.1:{}", self.port.get()?),
            password: self.password.clone(),
        })
        .ok()
    }

    pub(super) fn exited(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.as_mut().map_or(Ok(None), Child::exited)
    }

    /// End the server, by force once `grace` has passed. It has ended when this answers `Ok`.
    /// This blocks its thread.
    pub(super) fn stop(mut self, grace: Duration) -> io::Result<()> {
        self.child.take().map_or(Ok(()), |child| child.stop(grace))
    }
}

impl Drop for PrivateServer {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            // The stop can take seconds, and this may be an async thread.
            let _ = std::thread::Builder::new()
                .name("opencode-private-stop".into())
                .spawn(move || child.stop(STOP_GRACE));
        }
    }
}

/// Read `output` to its end and keep nothing of it but the announced port.
fn read_port(mut output: impl Read, found: &OnceLock<u16>) {
    let mut start = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        let read = match output.read(&mut chunk) {
            Ok(0) => return,
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return,
        };
        if found.get().is_some() || start.len() > ANNOUNCED_WITHIN {
            continue;
        }
        start.extend_from_slice(&chunk[..read]);
        if let Some(port) = announced_port(&start) {
            let _ = found.set(port);
            start = Vec::new();
        }
    }
}

/// The port in the server's own line about it, which has to be complete.
fn announced_port(log: &[u8]) -> Option<u16> {
    const LINE: &[u8] = b"server listening on http://127.0.0.1:";
    log.split_inclusive(|byte| *byte == b'\n')
        .filter_map(|line| line.strip_suffix(b"\n")?.strip_prefix(LINE))
        .find_map(|port| std::str::from_utf8(port).ok()?.trim_end().parse().ok())
}

#[cfg(not(windows))]
struct Child(identity::OwnedChild);

#[cfg(not(windows))]
impl Child {
    fn spawn(
        mut command: Command,
        environment: HostEnvironment,
        output: PipeWriter,
    ) -> Result<Self, HostError> {
        use std::process::Stdio;
        command
            .stdin(Stdio::null())
            .stdout(output)
            .stderr(Stdio::null());
        Ok(Self(identity::OwnedChild::spawn_watched_with(
            &mut command,
            &[],
            environment,
        )?))
    }

    fn exited(&mut self) -> io::Result<Option<ExitStatus>> {
        self.0.peek_exit()
    }

    fn stop(mut self, grace: Duration) -> io::Result<()> {
        let process = self.0.process();
        // A refused TERM is followed by the kill of our own unreaped child.
        let _ = process.signal(identity::TERM);
        let deadline = std::time::Instant::now() + grace;
        while process.peek_exit()?.is_none() {
            if std::time::Instant::now() >= deadline {
                self.0.kill()?;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        self.0.wait().map(drop)
    }
}

#[cfg(windows)]
struct Child(identity::WindowsOwnedChild);

#[cfg(windows)]
impl Child {
    fn spawn(
        command: Command,
        environment: HostEnvironment,
        output: PipeWriter,
    ) -> Result<Self, HostError> {
        use identity::{
            windows_inheritable, windows_launch_environment, WindowsLaunch, WindowsOwnedChild,
            WindowsStdio,
        };
        use std::{fs, os::windows::io::AsHandle, path::Path};
        let input = windows_inheritable(fs::File::open("NUL")?.as_handle())?;
        let errors = fs::OpenOptions::new().write(true).open("NUL")?;
        let errors = windows_inheritable(errors.as_handle())?;
        let output = windows_inheritable(output.as_handle())?;
        let args: Vec<_> = command.get_args().map(ToOwned::to_owned).collect();
        let clear = matches!(environment, HostEnvironment::Clear);
        let environment = windows_launch_environment(&command, clear)?;
        Ok(Self(WindowsOwnedChild::spawn_recorded(
            WindowsLaunch {
                executable: Path::new(command.get_program()),
                args: &args,
                environment: Some(&environment),
                working_dir: command.get_current_dir(),
                stdio: WindowsStdio {
                    stdin: input.as_handle(),
                    stdout: output.as_handle(),
                    stderr: errors.as_handle(),
                },
                inherited_handles: &[],
            },
            |_| Ok(()),
        )?))
    }

    fn exited(&mut self) -> io::Result<Option<ExitStatus>> {
        self.0.try_wait()
    }

    /// The server takes no word to end on Windows, and what it has committed is safe.
    fn stop(mut self, _: Duration) -> io::Result<()> {
        self.0.end_job()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINE: &str = "server listening on http://127.0.0.1:";

    #[test]
    fn the_port_is_read_from_a_complete_line_of_the_servers_own() {
        assert_eq!(announced_port(format!("{LINE}40").as_bytes()), None);
        assert_eq!(announced_port(format!("a {LINE}4000\n").as_bytes()), None);
        assert_eq!(
            announced_port(format!("noise\n{LINE}4000\nmore").as_bytes()),
            Some(4000)
        );
    }

    /// A server whose output nobody reads any more stops at a full pipe.
    #[test]
    fn the_output_is_read_to_its_end_after_the_port_was_found() {
        struct Output(io::Cursor<Vec<u8>>, Arc<OnceLock<usize>>);
        impl Read for Output {
            fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
                let read = self.0.read(into)?;
                if read == 0 {
                    let _ = self.1.set(self.0.position() as usize);
                }
                Ok(read)
            }
        }
        let text = format!("{LINE}4000\n{}", "x".repeat(3 * ANNOUNCED_WITHIN));
        let (length, ended) = (text.len(), Arc::new(OnceLock::new()));
        let found = OnceLock::new();
        read_port(Output(io::Cursor::new(text.into()), ended.clone()), &found);
        assert_eq!((found.get(), ended.get()), (Some(&4000), Some(&length)));
    }

    /// Whatever the server started is in its job and ends with it.
    #[cfg(windows)]
    #[test]
    fn nothing_of_the_server_is_left_after_a_stop() {
        use io::BufRead;
        let root = std::env::var_os("SystemRoot").unwrap();
        let shell =
            std::path::Path::new(&root).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
        let mut command = Command::new(shell);
        command
            .args(["-NoProfile", "-NonInteractive", "-Command"])
            .arg("[Console]::WriteLine('ready'); Start-Sleep 120");
        let (output, input) = io::pipe().unwrap();
        let mut child = Child::spawn(command, HostEnvironment::Inherit, input).unwrap();
        let identity = child.0.identity().clone();
        let mut output = io::BufReader::new(output);
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        assert_eq!(line.trim_end(), "ready");
        assert!(child.exited().unwrap().is_none());
        child.stop(Duration::ZERO).unwrap();
        assert!(thalamus_harness::process_identity::proven_gone(&identity));
        // The output ends only when no process holds it any more.
        assert_eq!(output.read_line(&mut line).unwrap(), 0);
    }
}
