//! The host's log, `<host id>.host.log`: what the host writes on its stdout and stderr,
//! copied by the holder with the host's secrets masked and capped per launch.
//!
//! The holder never hands the host the log file itself. Every line passes through one copy,
//! so the secrets the holder gave the host (its password, the Basic form of it a client
//! sends, its plugin's token) never reach the disk, and the launch's output is cut at
//! [`HOST_LOG_BYTES`]. The copy keeps reading past the cap, so a host that writes a lot
//! never blocks on a full pipe. A new launch keeps the previous launch's log beside it
//! ([`super::record::open_launch_log`]).

use std::io::{self, BufRead, Read, Write};
use std::sync::{Arc, Mutex};

/// How much of one launch's output the log keeps.
pub const HOST_LOG_BYTES: usize = 1 << 20;

/// The longest piece of one line the copy reads at a time; the rest of a longer line is
/// read and dropped, so a host that never ends a line can't make the holder buffer it.
const LINE_BYTES: usize = 64 << 10;

/// The host's log, shared by every copy into it.
#[derive(Clone)]
pub struct HostLog(Arc<Mutex<Inner>>);

struct Inner {
    file: std::fs::File,
    written: usize,
    limit: usize,
    /// Masked wherever they appear in a line.
    secrets: Vec<String>,
    cut: bool,
}

impl HostLog {
    /// Write into `file` up to `limit` bytes, with each of `secrets` masked.
    pub fn new(file: std::fs::File, limit: usize, secrets: Vec<String>) -> Self {
        let secrets = secrets
            .into_iter()
            .filter(|secret| !secret.is_empty())
            .collect();
        Self(Arc::new(Mutex::new(Inner {
            file,
            written: 0,
            limit,
            secrets,
            cut: false,
        })))
    }

    /// Copy one line, masked, while the cap allows. A write that fails is ignored: the log
    /// must never stop the copy, or the host would block on its pipe.
    pub fn line(&self, line: &[u8]) {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if inner.cut {
            return;
        }
        let mut text = String::from_utf8_lossy(line).into_owned();
        for secret in &inner.secrets {
            text = text.replace(secret.as_str(), "[redacted]");
        }
        let room = inner.limit - inner.written;
        let mut bytes = text.into_bytes();
        if bytes.len() > room {
            bytes.truncate(room);
            inner.cut = true;
        }
        if inner.file.write_all(&bytes).is_ok() {
            inner.written += bytes.len();
        }
        if inner.cut {
            let _ = inner
                .file
                .write_all(b"\n[the rest of this launch's output is not kept]\n");
        }
    }

    /// The longest secret, so a line cut short never ends in the first part of one.
    fn longest_secret(&self) -> usize {
        let inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        inner.secrets.iter().map(String::len).max().unwrap_or(0)
    }

    /// Copy `output` line by line on a thread of its own until it ends, telling `each`
    /// every line as the host wrote it (unmasked, for the holder's own reading).
    pub fn follow(
        &self,
        output: impl Read + Send + 'static,
        name: &str,
        mut each: impl FnMut(&[u8]) + Send + 'static,
    ) -> io::Result<std::thread::JoinHandle<()>> {
        let log = self.clone();
        std::thread::Builder::new()
            .name(format!("holder-host-{name}"))
            .spawn(move || {
                let mut reader = io::BufReader::new(output);
                let mut line = Vec::new();
                loop {
                    line.clear();
                    match (&mut reader)
                        .take(LINE_BYTES as u64)
                        .read_until(b'\n', &mut line)
                    {
                        Ok(0) | Err(_) => return,
                        Ok(_) => {}
                    }
                    each(&line);
                    if line.last() != Some(&b'\n') && line.len() == LINE_BYTES {
                        // Too long to keep whole. Drop the end that might hold the start of
                        // a secret, mark the cut, and read the rest of the line away.
                        line.truncate(LINE_BYTES - log.longest_secret());
                        line.extend_from_slice(b" [line cut]\n");
                        log.line(&line);
                        if !skip_line(&mut reader) {
                            return;
                        }
                        continue;
                    }
                    log.line(&line);
                }
            })
    }
}

/// Read and drop the rest of the line `reader` is in; false once the output has ended.
fn skip_line(reader: &mut impl BufRead) -> bool {
    loop {
        let (found, taken) = match reader.fill_buf() {
            Ok([]) | Err(_) => return false,
            Ok(buffer) => match buffer.iter().position(|byte| *byte == b'\n') {
                Some(at) => (true, at + 1),
                None => (false, buffer.len()),
            },
        };
        reader.consume(taken);
        if found {
            return true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copied(limit: usize, secrets: &[&str], output: &[u8]) -> String {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("host.log");
        let log = HostLog::new(
            std::fs::File::create(&path).unwrap(),
            limit,
            secrets.iter().map(|secret| (*secret).to_owned()).collect(),
        );
        log.follow(io::Cursor::new(output.to_vec()), "test", |_| {})
            .unwrap()
            .join()
            .unwrap();
        std::fs::read_to_string(&path).unwrap()
    }

    /// Every secret is masked, and a line is copied as written otherwise.
    #[test]
    fn secrets_never_reach_the_log() {
        let text = copied(
            HOST_LOG_BYTES,
            &["pa55word", "Basic b3BlbmNvZGU6cGE1NXdvcmQ="],
            b"login with pa55word\nAuthorization: Basic b3BlbmNvZGU6cGE1NXdvcmQ=\nplain\n",
        );
        assert_eq!(
            text,
            "login with [redacted]\nAuthorization: [redacted]\nplain\n"
        );
    }

    /// Output past the cap is read and dropped, and the log says so.
    #[test]
    fn a_launch_keeps_only_its_cap() {
        let text = copied(10, &[], b"0123456789abcdef\nmore\n");
        assert_eq!(
            text,
            "0123456789\n[the rest of this launch's output is not kept]\n"
        );
    }

    /// A line too long to keep is cut, and the cut never leaves the first part of a secret
    /// behind; the next line is copied as usual.
    #[test]
    fn a_line_cut_short_never_ends_in_part_of_a_secret() {
        let secret = "s3cr3t-s3cr3t";
        let mut line = "x".repeat(LINE_BYTES - 5);
        line.push_str(secret);
        line.push_str("tail\nnext\n");
        let text = copied(HOST_LOG_BYTES, &[secret], line.as_bytes());
        assert!(!text.contains("s3cr"), "part of a secret was kept");
        assert!(
            text.ends_with(" [line cut]\nnext\n"),
            "{}",
            &text[text.len() - 40..]
        );
    }
}
