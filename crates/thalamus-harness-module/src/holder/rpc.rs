//! A host that speaks line records on its stdin and stdout, as Pi does in RPC mode, kept by
//! its holder: the holder alone holds Pi's stdin and stdout, so a module restart never
//! closes them, and Pi never sees its module go.
//!
//! Each line Pi writes becomes one event in the holder's buffer, which the attached
//! instance takes through its subscription. A line longer than [`RECORD_KEEP`] bytes is
//! kept only in part, as the module's own reader would keep it; the rest of it is read and
//! dropped, so Pi never waits on a full pipe. Each command the instance sends is one
//! `mutate`, written to Pi's stdin as one line ([`Rpc::write_line`]).
//!
//! An extension inside Pi may ask its user a question (`extension_ui_request` with method
//! `select`, `confirm`, `input` or `editor`) and Pi waits for the answer. The attached
//! instance answers it; while none is attached the holder answers it cancelled itself, as it
//! does every question still open when an instance detaches, so Pi never blocks on a module
//! that is gone.

use serde::Deserialize;
use std::collections::BTreeSet;
use std::io;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// How much of one of Pi's lines the holder keeps: one byte more than the module's reader
/// keeps whole, so a line cut here still reads as a long one there.
pub const RECORD_KEEP: usize = (1 << 20) + 1;

/// How long a stop waits for Pi to end by itself once its stdin is closed (Pi's orderly
/// shutdown), before the keeper's ladder ends it.
pub const STDIN_GRACE: Duration = Duration::from_secs(5);

/// How a line to the host went.
#[derive(Debug)]
pub enum Written {
    Done,
    /// Nothing of it reached the host.
    NotSent(String),
    /// Part of it may have reached the host.
    Lost(String),
}

/// The fields of one of Pi's records that say whether it is a question.
#[derive(Deserialize)]
struct Head {
    #[serde(rename = "type")]
    kind: Option<String>,
    method: Option<String>,
    id: Option<serde_json::Value>,
}

/// The id of the question `line` asks, when it is one Pi waits on an answer for.
fn question_id(line: &str) -> Option<serde_json::Value> {
    if !line.contains("extension_ui_request") {
        return None;
    }
    let head: Head = serde_json::from_str(line).ok()?;
    (head.kind.as_deref() == Some("extension_ui_request")
        && matches!(
            head.method.as_deref(),
            Some("select" | "confirm" | "input" | "editor")
        ))
    .then_some(head.id)
    .flatten()
}

/// The id of the question `line` answers, when it is an answer.
fn answer_id(line: &str) -> Option<serde_json::Value> {
    if !line.contains("extension_ui_response") {
        return None;
    }
    let head: Head = serde_json::from_str(line).ok()?;
    (head.kind.as_deref() == Some("extension_ui_response"))
        .then_some(head.id)
        .flatten()
}

/// The holder's side of the host's stdin.
pub struct Rpc {
    stdin: tokio::sync::Mutex<Option<tokio::process::ChildStdin>>,
    /// Questions asked while an instance was attached and not answered yet, by their id's
    /// JSON text.
    questions: std::sync::Mutex<BTreeSet<String>>,
}

impl Rpc {
    pub fn new(stdin: std::process::ChildStdin) -> io::Result<Self> {
        Ok(Self {
            stdin: tokio::sync::Mutex::new(Some(tokio::process::ChildStdin::from_std(stdin)?)),
            questions: std::sync::Mutex::new(BTreeSet::new()),
        })
    }

    /// Write `line` and its newline to the host's stdin.
    pub async fn write_line(&self, line: &str) -> Written {
        if line.contains('\n') {
            return Written::NotSent("a record must be one line".into());
        }
        if let Some(id) = answer_id(line) {
            self.questions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&id.to_string());
        }
        let mut stdin = self.stdin.lock().await;
        let Some(pipe) = stdin.as_mut() else {
            return Written::NotSent("the host's stdin is closed".into());
        };
        let mut bytes = Vec::with_capacity(line.len() + 1);
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
        let mut sent = 0;
        while sent < bytes.len() {
            match pipe.write(&bytes[sent..]).await {
                Ok(0) => break,
                Ok(n) => sent += n,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if sent == 0 => return Written::NotSent(error.to_string()),
                Err(error) => return Written::Lost(error.to_string()),
            }
        }
        if sent == 0 {
            return Written::NotSent("the host's stdin is closed".into());
        }
        if sent < bytes.len() {
            return Written::Lost(format!("{sent} of {} bytes written", bytes.len()));
        }
        match pipe.flush().await {
            Ok(()) => Written::Done,
            Err(error) => Written::Lost(error.to_string()),
        }
    }

    /// Close the host's stdin, which Pi takes as an orderly shutdown.
    pub async fn close_stdin(&self) {
        self.stdin.lock().await.take();
    }

    /// Whether the host's stdin is still open.
    pub async fn open(&self) -> bool {
        self.stdin.lock().await.is_some()
    }

    /// A question in `line`, asked while an instance is attached: kept until it is
    /// answered. Answers the question's id, for a question.
    pub fn asked(&self, line: &str) -> Option<serde_json::Value> {
        question_id(line)
    }

    /// Keep question `id` open until the attached instance answers it.
    pub fn keep_open(&self, id: &serde_json::Value) {
        self.questions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(id.to_string());
    }

    /// Answer question `id` cancelled.
    pub async fn cancel(&self, id: serde_json::Value) {
        let answer =
            serde_json::json!({"type": "extension_ui_response", "id": id, "cancelled": true});
        if let Written::Done = self.write_line(&answer.to_string()).await {
            eprintln!("holder_question_cancelled: id={id}");
        }
    }

    /// Answer every question still open cancelled: the instance that would have answered
    /// them is gone.
    pub async fn cancel_open(&self) {
        let open = std::mem::take(&mut *self.questions.lock().unwrap_or_else(|p| p.into_inner()));
        for id in open {
            if let Ok(id) = serde_json::from_str(&id) {
                self.cancel(id).await;
            }
        }
    }
}

/// Read the host's stdout to its end, handing each line to `record`, cut to
/// [`RECORD_KEEP`] bytes.
pub async fn follow(stdout: std::process::ChildStdout, mut record: impl FnMut(String)) {
    let Ok(stdout) = tokio::process::ChildStdout::from_std(stdout) else {
        return;
    };
    let mut reader = tokio::io::BufReader::with_capacity(64 << 10, stdout);
    let mut line = Vec::new();
    let mut cut = false;
    loop {
        let (consumed, ended_line) = {
            let Ok(available) = reader.fill_buf().await else {
                return;
            };
            if available.is_empty() {
                if !line.is_empty() {
                    record(String::from_utf8_lossy(&line).into_owned());
                }
                return;
            }
            let (take, ended) = match available.iter().position(|b| *b == b'\n') {
                Some(at) => (at, true),
                None => (available.len(), false),
            };
            if !cut {
                let room = RECORD_KEEP - line.len();
                line.extend_from_slice(&available[..take.min(room)]);
                cut = take > room;
            }
            (if ended { take + 1 } else { take }, ended)
        };
        reader.consume(consumed);
        if ended_line {
            record(String::from_utf8_lossy(&line).into_owned());
            line.clear();
            cut = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only the four kinds of question Pi waits on are kept for an answer, by their id; a
    /// notice or a record that merely mentions the word is not a question.
    #[test]
    fn questions_and_answers_are_told_by_their_type_and_method() {
        for method in ["select", "confirm", "input", "editor"] {
            let line = format!(
                r#"{{"type":"extension_ui_request","id":"q-{method}","method":"{method}"}}"#
            );
            assert_eq!(
                question_id(&line),
                Some(serde_json::json!(format!("q-{method}")))
            );
        }
        assert_eq!(
            question_id(r#"{"type":"extension_ui_request","id":"n","method":"notify"}"#),
            None
        );
        assert_eq!(
            question_id(r#"{"type":"message_end","text":"extension_ui_request"}"#),
            None
        );
        assert_eq!(
            answer_id(r#"{"type":"extension_ui_response","id":7,"cancelled":true}"#),
            Some(serde_json::json!(7))
        );
        assert_eq!(answer_id(r#"{"type":"prompt","id":"thalamus-1"}"#), None);
    }

    /// A line longer than the holder keeps is cut to [`RECORD_KEEP`] bytes, and the lines
    /// around it come through whole.
    #[tokio::test]
    async fn a_long_line_is_cut_and_its_neighbours_kept() {
        let (reader, writer) = std::io::pipe().unwrap();
        let long = "x".repeat(RECORD_KEEP + 5000);
        let feeder = std::thread::spawn(move || {
            use std::io::Write;
            let mut writer = writer;
            writeln!(writer, "first").unwrap();
            writeln!(writer, "{long}").unwrap();
            write!(writer, "last").unwrap();
        });
        let stdout: std::process::ChildStdout = std::os::fd::OwnedFd::from(reader).into();
        let mut lines = Vec::new();
        follow(stdout, |line| lines.push(line)).await;
        feeder.join().unwrap();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], "first");
        assert_eq!(lines[1].len(), RECORD_KEEP);
        assert_eq!(lines[2], "last");
    }
}
