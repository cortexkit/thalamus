//! The host's log, `<host id>.host.log`: what the host writes on its stdout and stderr,
//! copied by the holder with the host's secrets masked and capped per launch.
//!
//! The holder never hands the host the log file itself. Every line passes through one copy,
//! so the secrets the holder gave the host (its password, the Basic form of it a client
//! sends, its plugin token, and launch and relay tokens) never reach the disk, and the launch's output is cut at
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

/// Both platform launchers use the same masks, including for a separate Pi stderr log.
pub(super) fn launch_masks(
    env: &std::collections::BTreeMap<String, String>,
    plugin: Option<&str>,
    basic: Option<(&str, &str)>,
) -> Vec<String> {
    use base64::Engine;
    let mut masks: Vec<_> = [crate::pi_hosted::LAUNCH_ENV, crate::vault_relay::TOKEN_ENV]
        .into_iter()
        .filter_map(|name| env.get(name).cloned())
        .chain(plugin.map(str::to_owned))
        .collect();
    if let Some((username, password)) = basic {
        masks.push(password.to_owned());
        masks.push(format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"))
        ));
    }
    masks
}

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
    mark_cut: bool,
}

impl HostLog {
    /// Write into `file` up to `limit` bytes, with each of `secrets` masked.
    pub fn new(file: std::fs::File, limit: usize, secrets: Vec<String>) -> Self {
        Self::with_cut_marker(file, limit, secrets, true)
    }

    /// The separate stderr file has a strict byte cap, including any marker.
    pub(super) fn stderr(file: std::fs::File, limit: usize, secrets: Vec<String>) -> Self {
        Self::with_cut_marker(file, limit, secrets, false)
    }

    fn with_cut_marker(
        file: std::fs::File,
        limit: usize,
        secrets: Vec<String>,
        mark_cut: bool,
    ) -> Self {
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
            mark_cut,
        })))
    }

    /// Copy one line, masked, while the cap allows. A write that fails is ignored: the log
    /// must never stop the copy, or the host would block on its pipe.
    pub fn line(&self, line: &[u8]) {
        self.piece(line, false);
    }

    /// Copy `piece`, masked ([`mask`]), while the cap allows; `cut_short` says it is the
    /// start of a line too long to keep, whose rest is dropped. The one place a piece is
    /// masked and written, so a whole line and a cut one are masked alike.
    ///
    /// A known limit: the lock is held across the write, and stdout and stderr share it. A
    /// write that blocks rather than fails (a stalled disk, a log that is a pipe nobody
    /// reads) therefore stops the copy of the other stream as well, and a host that keeps
    /// writing to that stream then blocks once its pipe is full.
    fn piece(&self, piece: &[u8], cut_short: bool) {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if inner.cut {
            return;
        }
        let mut masked = mask(piece, &inner.secrets, cut_short);
        if cut_short {
            masked.extend_from_slice(b" [line cut]\n");
        }
        let room = inner.limit - inner.written;
        let mut bytes = String::from_utf8_lossy(&masked).into_owned().into_bytes();
        if bytes.len() > room {
            bytes.truncate(room);
            inner.cut = true;
        }
        if inner.file.write_all(&bytes).is_ok() {
            inner.written += bytes.len();
        }
        if inner.cut && inner.mark_cut {
            let _ = inner
                .file
                .write_all(b"\n[the rest of this launch's output is not kept]\n");
        }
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
                        // Too long to keep whole: keep its start, masked and marked as cut,
                        // and read the rest of the line away.
                        log.piece(&line, true);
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

/// `piece` with every byte of every whole occurrence of a secret replaced: each run of such
/// bytes becomes one `[redacted]`, overlapping or adjacent occurrences included. When the
/// piece is `cut_short`, a secret may also begin in it and go on past its end, so its
/// longest ending that is the start of a secret is dropped too (nothing when there is
/// none): no text that could be a secret's first bytes is kept, and no ordinary text is
/// thrown away for it.
///
/// The work is on bytes, before the piece is read as UTF-8: a piece cut in the middle of a
/// character would otherwise turn the start of a non-ASCII secret into a replacement
/// character that no longer matches it.
fn mask(piece: &[u8], secrets: &[String], cut_short: bool) -> Vec<u8> {
    let mut covered = vec![false; piece.len()];
    for secret in secrets.iter().map(String::as_bytes) {
        if secret.len() > piece.len() {
            continue;
        }
        for start in 0..=piece.len() - secret.len() {
            if &piece[start..start + secret.len()] == secret {
                covered[start..start + secret.len()].fill(true);
            }
        }
    }
    let mut end = piece.len();
    if cut_short {
        let longest = secrets.iter().map(String::len).max().unwrap_or(0);
        for kept in (1..longest.min(piece.len() + 1)).rev() {
            let ending = &piece[piece.len() - kept..];
            if secrets
                .iter()
                .any(|secret| secret.len() > kept && secret.as_bytes().starts_with(ending))
            {
                end = piece.len() - kept;
                break;
            }
        }
    }
    let mut masked = Vec::with_capacity(end);
    let mut at = 0;
    while at < end {
        if covered[at] {
            masked.extend_from_slice(b"[redacted]");
            while at < end && covered[at] {
                at += 1;
            }
        } else {
            masked.push(piece[at]);
            at += 1;
        }
    }
    masked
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
        assert_eq!(
            text,
            format!("{} [line cut]\nnext\n", "x".repeat(LINE_BYTES - 5))
        );
    }

    /// The first line of `text`, as copied.
    fn first_line(text: &str) -> &str {
        text.split_inclusive('\n').next().unwrap()
    }

    /// A secret wholly inside a cut line, across where a fixed trim by the secret's length
    /// would cut, is masked whole: the log keeps no first bytes of it, only the text after
    /// it up to the cut.
    #[test]
    fn a_secret_across_the_cut_point_is_masked_whole() {
        let secret = "s3cr3t-s3cr3t";
        assert_eq!(secret.len(), 13);
        let mut line = "x".repeat(LINE_BYTES - secret.len() - 3);
        line.push_str(secret);
        line.push_str("xxxmore\nnext\n");
        let text = copied(HOST_LOG_BYTES, &[secret], line.as_bytes());
        assert_eq!(
            first_line(&text),
            format!(
                "{}[redacted]xxx [line cut]\n",
                "x".repeat(LINE_BYTES - secret.len() - 3)
            )
        );
        assert!(text.ends_with("[redacted]xxx [line cut]\nnext\n"));
        for kept in 3..secret.len() {
            assert!(
                !text.contains(&secret[..kept]),
                "{kept} bytes of the secret kept"
            );
        }
    }

    /// A secret well inside a cut line is masked and the ordinary text after it is kept
    /// to the cut: nothing is trimmed for a secret that isn't there.
    #[test]
    fn a_cut_line_keeps_its_ordinary_text_to_the_cut() {
        let secret = "s3cr3t-s3cr3t";
        let mut line = "x".repeat(1000);
        line.push_str(secret);
        line.push_str(&"y".repeat(LINE_BYTES - 1000 - secret.len()));
        line.push_str("more\nnext\n");
        let text = copied(HOST_LOG_BYTES, &[secret], line.as_bytes());
        assert_eq!(
            first_line(&text),
            format!(
                "{}[redacted]{} [line cut]\n",
                "x".repeat(1000),
                "y".repeat(LINE_BYTES - 1000 - secret.len())
            )
        );
    }

    /// Two secrets, one the start of the other, with the cut inside the longer: neither
    /// leaves a byte in the log.
    #[test]
    fn a_cut_inside_a_longer_secret_keeps_nothing_of_either() {
        let (short, long) = ("s3cr3t", "s3cr3t-and-more");
        let mut line = "x".repeat(LINE_BYTES - 9);
        line.push_str(long);
        line.push_str("\nnext\n");
        let text = copied(HOST_LOG_BYTES, &[short, long], line.as_bytes());
        assert_eq!(
            text,
            format!("{} [line cut]\nnext\n", "x".repeat(LINE_BYTES - 9))
        );
    }
}
