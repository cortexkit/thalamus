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

pub(super) struct StartupLog {
    stop: Arc<AtomicBool>,
    reader: Option<JoinHandle<io::Result<()>>>,
}

impl StartupLog {
    pub(super) fn open(
        path: &Path,
        password: &str,
        bridge_token: Option<&str>,
    ) -> io::Result<(Self, Stdio, Stdio)> {
        let file = super::private_file(path)?;
        let (reader, writer) = UnixStream::pair()?;
        reader.set_read_timeout(Some(Duration::from_millis(25)))?;
        let stderr = writer.try_clone()?;
        let stdout: OwnedFd = writer.into();
        let stderr: OwnedFd = stderr.into();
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
        let requested_stop = stop.clone();
        let reader = std::thread::Builder::new()
            .name("opencode-startup-log".into())
            .spawn(move || drain(reader, file, secrets, requested_stop))?;
        Ok((
            Self {
                stop,
                reader: Some(reader),
            },
            stdout.into(),
            stderr.into(),
        ))
    }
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
    fn feed(&mut self, bytes: &[u8], finish: bool) -> Vec<u8> {
        self.pending.extend_from_slice(bytes);
        let longest = self.secrets.iter().map(Vec::len).max().unwrap_or(1);
        let mut offset = 0;
        let mut output = Vec::with_capacity(self.pending.len());
        // Retain a suffix until the next read: a password may straddle arbitrary OS chunks.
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
