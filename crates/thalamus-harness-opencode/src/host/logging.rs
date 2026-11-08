use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use base64::Engine;

pub(super) const LOG_LIMIT: usize = 1024 * 1024;
pub(super) const IDLE_FLUSH_INTERVAL: Duration = Duration::from_millis(25);

pub(super) struct StartupLog {
    stop: Arc<AtomicBool>,
    reader: Option<JoinHandle<io::Result<()>>>,
    announced: Arc<OnceLock<u16>>,
}

impl StartupLog {
    /// The server's stdout and stderr, both drained into `path` with every credential
    /// redacted.
    pub(super) fn open(
        path: &Path,
        password: &str,
        bridge_token: Option<&str>,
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
        let announced = Arc::new(OnceLock::new());
        let stdout: OwnedFd = writer.into();
        let stderr: OwnedFd = stderr.into();
        let requested_stop = stop.clone();
        let announcement = Announcement {
            line: Vec::new(),
            overlong: false,
            port: announced.clone(),
        };
        let reader = std::thread::Builder::new()
            .name("opencode-startup-log".into())
            .spawn(move || drain(reader, file, secrets, announcement, requested_stop))?;
        Ok((
            Self {
                stop,
                reader: Some(reader),
                announced,
            },
            stdout.into(),
            stderr.into(),
        ))
    }

    /// The port the server announced it is listening on, once it has.
    pub(super) fn announced_port(&self) -> Option<u16> {
        self.announced.get().copied()
    }
}

/// The prefix of the line OpenCode 2 (2.0.26 and 2.2.3 alike) prints on stdout once its
/// server is listening; the port it bound follows it.
const ANNOUNCEMENT: &[u8] = b"server listening on http://127.0.0.1:";

/// Finds the server's listening announcement in its output. The server is told to bind
/// port 0, so this line is the only place the port it got is reported.
struct Announcement {
    line: Vec<u8>,
    /// The current line outgrew any announcement, so it is skipped up to its newline.
    overlong: bool,
    port: Arc<OnceLock<u16>>,
}

impl Announcement {
    fn feed(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if self.port.get().is_some() {
                return;
            }
            if byte == b'\n' {
                if !self.overlong {
                    if let Some(port) = announced_port(&self.line) {
                        let _ = self.port.set(port);
                    }
                }
                self.line.clear();
                self.overlong = false;
            } else if self.line.len() < ANNOUNCEMENT.len() + 8 {
                self.line.push(byte);
            } else {
                self.overlong = true;
            }
        }
    }
}

/// The port in `line` when the whole line is the server's listening announcement.
fn announced_port(line: &[u8]) -> Option<u16> {
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let digits = line.strip_prefix(ANNOUNCEMENT)?;
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(digits)
        .ok()?
        .parse()
        .ok()
        .filter(|port| *port != 0)
}

impl Drop for StartupLog {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn drain(
    mut reader: UnixStream,
    mut file: File,
    secrets: Vec<Vec<u8>>,
    mut announcement: Announcement,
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
                announcement.feed(&buffer[..n]);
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

    fn announcement() -> Announcement {
        Announcement {
            line: Vec::new(),
            overlong: false,
            port: Arc::new(OnceLock::new()),
        }
    }

    /// OpenCode 2's announcement is found even when it arrives in pieces, after other
    /// output and among stderr log lines, and only its first port counts.
    #[test]
    fn the_listening_announcement_names_the_port() {
        let mut found = announcement();
        found.feed(b"timestamp=1 level=INFO message=\"started\"\nserver listening on ht");
        assert_eq!(found.port.get(), None);
        found.feed(b"tp://127.0.0.1:39261\r");
        assert_eq!(found.port.get(), None, "a line counts only once it ends");
        found.feed(b"\nserver listening on http://127.0.0.1:40000\n");
        assert_eq!(found.port.get(), Some(&39261));
    }

    /// Nothing but the whole announcement line names a port.
    #[test]
    fn other_lines_name_no_port() {
        for line in [
            &b"opencode server listening on http://127.0.0.1:4096\n"[..],
            b"server listening on http://127.0.0.1:4096 again\n",
            b"server listening on http://127.0.0.1:\n",
            b"server listening on http://127.0.0.1:0\n",
            b"server listening on http://127.0.0.1:65536\n",
            b"server listening on http://localhost:4096\n",
        ] {
            let mut found = announcement();
            found.feed(line);
            assert_eq!(found.port.get(), None, "{}", String::from_utf8_lossy(line));
        }
        // A long line ending in the announcement's text is not the announcement.
        let mut found = announcement();
        let mut long = vec![b'x'; 4096];
        long.extend_from_slice(b"server listening on http://127.0.0.1:4096\n");
        found.feed(&long);
        assert_eq!(found.port.get(), None);
        found.feed(b"server listening on http://127.0.0.1:4097\n");
        assert_eq!(found.port.get(), Some(&4097));
    }
    struct Collector {
        child: Child,
        log: Option<StartupLog>,
        root: PathBuf,
        path: PathBuf,
    }

    impl Collector {
        fn new() -> Self {
            let root = crate::test_scratch_dir("opencode-idle-log");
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
