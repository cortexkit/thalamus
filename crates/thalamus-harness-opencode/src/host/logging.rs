use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use base64::Engine;

pub(super) const LOG_LIMIT: usize = 1024 * 1024;
pub(super) const IDLE_FLUSH_INTERVAL: Duration = Duration::from_millis(25);

pub(super) struct StartupLog {
    stop: Arc<AtomicBool>,
    reader: Option<JoinHandle<io::Result<()>>>,
    stdout_reader: Option<JoinHandle<io::Result<()>>>,
    bound_port: Option<tokio::sync::oneshot::Receiver<u16>>,
}

impl StartupLog {
    pub(super) fn open(
        path: &Path,
        password: &str,
        bridge_token: Option<&str>,
    ) -> io::Result<(Self, Stdio, Stdio)> {
        Self::open_inner(path, password, bridge_token, false)
    }

    pub(super) fn open_with_port(
        path: &Path,
        password: &str,
        bridge_token: Option<&str>,
    ) -> io::Result<(Self, Stdio, Stdio)> {
        Self::open_inner(path, password, bridge_token, true)
    }

    pub(super) fn take_bound_port(&mut self) -> Option<tokio::sync::oneshot::Receiver<u16>> {
        self.bound_port.take()
    }

    fn open_inner(
        path: &Path,
        password: &str,
        bridge_token: Option<&str>,
        discover_port: bool,
    ) -> io::Result<(Self, Stdio, Stdio)> {
        let file = super::private_file(path)?;
        let (reader, writer) = UnixStream::pair()?;
        reader.set_read_timeout(Some(IDLE_FLUSH_INTERVAL))?;
        let stderr = writer.try_clone()?;
        let mut secrets = vec![
            password.as_bytes().to_vec(),
            base64::engine::general_purpose::STANDARD
                .encode(format!("opencode:{password}"))
                .into_bytes(),
        ];
        if let Some(token) = bridge_token {
            secrets.push(token.as_bytes().to_vec());
        }
        let stop = Arc::new(AtomicBool::new(false));
        let (stdout, stdout_reader, bound_port) = if discover_port {
            let (stdout_reader, stdout_writer) = UnixStream::pair()?;
            stdout_reader.set_read_timeout(Some(IDLE_FLUSH_INTERVAL))?;
            writer.set_write_timeout(Some(Duration::from_millis(100)))?;
            let (send, receive) = tokio::sync::oneshot::channel();
            let stdout_stop = stop.clone();
            let thread = std::thread::Builder::new()
                .name("opencode-bound-port".into())
                .spawn(move || {
                    super::bound_port::forward(stdout_reader, writer, send, stdout_stop)
                })?;
            (stdout_writer, Some(thread), Some(receive))
        } else {
            (writer, None, None)
        };
        let stdout: OwnedFd = stdout.into();
        let stderr: OwnedFd = stderr.into();
        let requested_stop = stop.clone();
        let reader = std::thread::Builder::new()
            .name("opencode-startup-log".into())
            .spawn(move || drain(reader, file, secrets, requested_stop))?;
        Ok((
            Self {
                stop,
                reader: Some(reader),
                stdout_reader,
                bound_port,
            },
            stdout.into(),
            stderr.into(),
        ))
    }
}

impl Drop for StartupLog {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(reader) = self.stdout_reader.take() {
            let _ = reader.join();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn drain(
    mut reader: UnixStream,
    mut file: File,
    secrets: Vec<Vec<u8>>,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let mut redactor = Redactor {
        secrets,
        pending: Vec::new(),
    };
    let mut written = 0;
    let mut buffer = [0u8; 8192];
    let mut stop_deadline = None;
    loop {
        // A descendant can retain an inherited output descriptor after the server exits.
        // Drain queued diagnostics, but do not let that descriptor block shutdown forever.
        if stop.load(Ordering::Acquire) {
            let deadline =
                stop_deadline.get_or_insert_with(|| Instant::now() + Duration::from_millis(100));
            if Instant::now() >= *deadline {
                break;
            }
        }
        match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => {
                // Keep consuming after the disk cap so verbose logging cannot stall readiness.
                if written < LOG_LIMIT {
                    write_capped(&mut file, &mut written, &redactor.feed(&buffer[..n], false))?;
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                if written < LOG_LIMIT {
                    write_capped(&mut file, &mut written, &redactor.flush_idle())?;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    write_capped(&mut file, &mut written, &redactor.feed(&[], true))?;
    file.sync_all()
}

fn write_capped(file: &mut File, written: &mut usize, bytes: &[u8]) -> io::Result<()> {
    let count = bytes.len().min(LOG_LIMIT.saturating_sub(*written));
    file.write_all(&bytes[..count])?;
    *written += count;
    Ok(())
}

struct Redactor {
    secrets: Vec<Vec<u8>>,
    pending: Vec<u8>,
}

impl Redactor {
    fn flush_idle(&mut self) -> Vec<u8> {
        let mut offset = 0;
        let mut output = Vec::with_capacity(self.pending.len());
        while offset < self.pending.len() {
            let remaining = &self.pending[offset..];
            // Only a suffix that could become a credential needs another read.
            // Include every registered representation, such as encoded Basic auth.
            if self
                .secrets
                .iter()
                .any(|secret| remaining.len() < secret.len() && secret.starts_with(remaining))
            {
                break;
            }
            if let Some(secret) = self
                .secrets
                .iter()
                .filter(|secret| !secret.is_empty() && remaining.starts_with(secret))
                .max_by_key(|secret| secret.len())
            {
                output.extend_from_slice(b"[redacted]");
                offset += secret.len();
            } else {
                output.push(self.pending[offset]);
                offset += 1;
            }
        }
        self.pending.drain(..offset);
        output
    }

    fn feed(&mut self, bytes: &[u8], finish: bool) -> Vec<u8> {
        self.pending.extend_from_slice(bytes);
        let longest = self.secrets.iter().map(Vec::len).max().unwrap_or(1);
        let mut offset = 0;
        let mut output = Vec::with_capacity(self.pending.len());
        // Retain a suffix for the next read or safe idle flush: credentials can straddle OS chunks.
        while offset < self.pending.len() && (finish || self.pending.len() - offset >= longest) {
            if let Some(secret) = self
                .secrets
                .iter()
                .find(|secret| self.pending[offset..].starts_with(secret))
            {
                output.extend_from_slice(b"[redacted]");
                offset += secret.len();
            } else {
                output.push(self.pending[offset]);
                offset += 1;
            }
        }
        self.pending.drain(..offset);
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::process::{Child, Command};

    fn credentials() -> Vec<Vec<u8>> {
        vec![
            b"password".to_vec(),
            // base64("opencode:password"), registered alongside the raw password.
            b"b3BlbmNvZGU6cGFzc3dvcmQ=".to_vec(),
            b"bridge-token".to_vec(),
        ]
    }

    #[test]
    fn split_credentials_stay_redacted_across_idle_gaps() {
        let secrets = credentials();
        for secret in &secrets {
            for split in 1..secret.len() {
                let mut redactor = Redactor {
                    secrets: secrets.clone(),
                    pending: Vec::new(),
                };
                let mut first = b"before ".to_vec();
                first.extend_from_slice(&secret[..split]);
                let mut output = redactor.feed(&first, false);
                output.extend(redactor.flush_idle());
                assert_eq!(output, b"before ", "idle flush exposed a credential prefix");
                let mut second = secret[split..].to_vec();
                second.push(b'\n');
                output.extend(redactor.feed(&second, false));
                output.extend(redactor.flush_idle());
                assert_eq!(output, b"before [redacted]\n");
                assert!(redactor.pending.is_empty());
            }
        }
    }

    #[test]
    fn idle_secret_prefix_stays_held_until_more_data() {
        let mut redactor = Redactor {
            secrets: credentials(),
            pending: Vec::new(),
        };
        let mut output = redactor.feed(b"before pass", false);
        output.extend(redactor.flush_idle());
        assert_eq!(output, b"before ");
        assert_eq!(redactor.pending, b"pass");
        assert!(redactor.flush_idle().is_empty());
        output.extend(redactor.feed(b"word\n", false));
        output.extend(redactor.flush_idle());
        assert_eq!(output, b"before [redacted]\n");
    }

    struct Collector {
        child: Child,
        log: Option<StartupLog>,
        root: PathBuf,
        path: PathBuf,
    }

    impl Collector {
        fn new() -> Self {
            let root = thalamus_core::test_scratch_dir("opencode-idle-log");
            std::fs::create_dir_all(&root).unwrap();
            let path = root.join("server.log");
            let (log, stdout, stderr) =
                StartupLog::open(&path, "password", Some("bridge-token")).unwrap();
            // Exercise the actual stdio handoff and reader configuration. The
            // producer flushes one stderr line, then stays alive without output.
            let child = Command::new("python3")
                .args([
                    "-u",
                    "-c",
                    "import sys; sys.stderr.write('last log tail\\n'); sys.stderr.flush(); sys.stdin.read(1)",
                ])
                .stdin(Stdio::piped())
                .stdout(stdout)
                .stderr(stderr)
                .spawn()
                .unwrap();
            Self {
                child,
                log: Some(log),
                root,
                path,
            }
        }

        fn wait_for(&self, expected: &[u8]) {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                let actual = std::fs::read(&self.path).unwrap();
                if actual == expected {
                    return;
                }
                assert!(
                    Instant::now() < deadline,
                    "idle log tail remained buffered: {actual:?}"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }

    impl Drop for Collector {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            drop(self.log.take());
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn idle_tail_is_written_without_more_input() {
        let mut collector = Collector::new();
        collector.wait_for(b"last log tail\n");
        assert!(
            collector.child.try_wait().unwrap().is_none(),
            "the line was observed only after producer exit"
        );
    }
}
