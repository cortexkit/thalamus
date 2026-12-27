//! A host that speaks line records on its stdin and stdout, as Pi does in RPC mode, kept by
//! its holder: the holder alone holds Pi's stdin and stdout, so a module restart never
//! closes them, and Pi never sees its module go.
//!
//! Each line Pi writes becomes one event in the holder's buffer, which the attached
//! instance takes through its subscription. A line longer than [`record_keep`] says is
//! kept only in part, as the module's own reader would keep it; the rest of it is read and
//! dropped, so Pi never waits on a full pipe. Each command the instance sends is one
//! `mutate`, written to Pi's stdin as one line ([`Rpc::write_line`]).
//!
//! An extension inside Pi may ask its user a question (`extension_ui_request` with method
//! `select`, `confirm`, `input` or `editor`) and Pi waits for the answer. The attached
//! instance answers it; while none is attached the holder answers it cancelled itself, as it
//! does every question still open when an instance detaches, so Pi never blocks on a module
//! that is gone.

use serde::de::{Deserializer, IgnoredAny, MapAccess, Visitor};
use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// How much of one of Pi's lines the holder keeps: one byte more than the module's reader
/// keeps whole, so a line cut here still reads as a long one there.
pub const RECORD_KEEP: usize = (1 << 20) + 1;

/// [`RECORD_KEEP`] for Pi's answer with its models, which is one line: a person with keys for
/// several services can have thousands of them. Pi writes 260 to 500 bytes for each, so this is
/// room for more than 5,000. A longer limit could pass [`super::protocol::MAX_LINE`] once the
/// line is written into an event.
pub const MODEL_LIST_KEEP: usize = (5 << 19) + 1;

/// How much is kept of the line that begins with `start`.
pub fn record_keep(start: &[u8]) -> usize {
    // Pi writes an answer's id, type and command first (`modes/rpc/rpc-mode.js` `success`).
    const LIST: &[u8] = br#""command":"get_available_models""#;
    let head = &start[..start.len().min(256)];
    if head.windows(LIST.len()).any(|part| part == LIST) {
        MODEL_LIST_KEEP
    } else {
        RECORD_KEEP
    }
}

/// How long a stop waits for Pi to end by itself once its stdin is closed (Pi's orderly
/// shutdown), before the keeper's ladder ends it.
pub const STDIN_GRACE: Duration = Duration::from_secs(5);

/// How a line to the host went.
#[derive(Debug)]
pub(crate) enum Written {
    Done,
    /// Nothing of it reached the host.
    NotSent(String),
    /// Part of it may have reached the host.
    Lost(String),
}

/// The fields of one of Pi's records that say whether it is a question.
#[derive(Default)]
struct Head {
    kind: Option<String>,
    method: Option<String>,
    id: Option<serde_json::Value>,
}

impl Head {
    /// The fields of `line`, `None` when it isn't JSON. Of a line that was cut off they are
    /// those before the cut: Pi writes them first.
    fn read(line: &str) -> Option<Self> {
        let mut head = Self::default();
        let mut reader = serde_json::Deserializer::from_str(line);
        match reader.deserialize_map(Fields(&mut head)) {
            Err(error) if !error.is_eof() => None,
            _ => Some(head),
        }
    }
}

struct Fields<'a>(&'a mut Head);

impl<'de> Visitor<'de> for Fields<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a record from Pi")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key::<String>()? {
            match &*key {
                "type" => self.0.kind = map.next_value()?,
                "method" => self.0.method = map.next_value()?,
                "id" => self.0.id = map.next_value()?,
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
}

/// The id of the question `line` asks, when it is one Pi waits on an answer for.
fn question_id(line: &str) -> Option<serde_json::Value> {
    if !line.contains("extension_ui_request") {
        return None;
    }
    let head = Head::read(line)?;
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
    let head = Head::read(line)?;
    (head.kind.as_deref() == Some("extension_ui_response"))
        .then_some(head.id)
        .flatten()
}

/// The holder's side of the host's stdin.
pub(crate) struct Rpc {
    stdin: tokio::sync::Mutex<Option<tokio::process::ChildStdin>>,
    /// Set for good by [`Rpc::cut_off`]: a write in progress gives up, and the host's stdin
    /// is closed.
    cut: tokio::sync::watch::Sender<bool>,
    /// Questions asked while an instance was attached and not answered yet, by their id's
    /// JSON text.
    questions: std::sync::Mutex<BTreeSet<String>>,
}

/// How [`write_all`] ended.
enum Wrote {
    /// This many bytes, and then the pipe ended or failed with the error, if any.
    Bytes(usize, Option<io::Error>),
    /// [`Rpc::cut_off`] ended the write after this many bytes.
    Cut(usize),
}

/// Write `bytes` to `pipe` and flush it, unless `cut` is set first.
async fn write_all(
    pipe: &mut tokio::process::ChildStdin,
    bytes: &[u8],
    cut: &mut tokio::sync::watch::Receiver<bool>,
) -> Wrote {
    let mut sent = 0;
    while sent < bytes.len() {
        let written = tokio::select! {
            biased;
            _ = cut.wait_for(|cut| *cut) => return Wrote::Cut(sent),
            written = pipe.write(&bytes[sent..]) => written,
        };
        match written {
            Ok(0) => return Wrote::Bytes(sent, None),
            Ok(n) => sent += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Wrote::Bytes(sent, Some(error)),
        }
    }
    let flushed = tokio::select! {
        biased;
        _ = cut.wait_for(|cut| *cut) => return Wrote::Cut(sent),
        flushed = pipe.flush() => flushed,
    };
    Wrote::Bytes(sent, flushed.err())
}

impl Rpc {
    pub fn new(stdin: std::process::ChildStdin) -> io::Result<Self> {
        Ok(Self {
            stdin: tokio::sync::Mutex::new(Some(tokio::process::ChildStdin::from_std(stdin)?)),
            cut: tokio::sync::watch::channel(false).0,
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
        let mut cut = self.cut.subscribe();
        let mut stdin = self.stdin.lock().await;
        if *cut.borrow() {
            stdin.take();
        }
        let Some(pipe) = stdin.as_mut() else {
            return Written::NotSent("the host's stdin is closed".into());
        };
        let mut bytes = Vec::with_capacity(line.len() + 1);
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
        let (sent, error) = match write_all(pipe, &bytes, &mut cut).await {
            Wrote::Bytes(sent, error) => (sent, error.map(|error| error.to_string())),
            Wrote::Cut(sent) => {
                // A stop's grace ran out with this line unwritten: the pipe is never
                // written again, since the host would read the rest of a cut line as the
                // start of the next.
                stdin.take();
                (sent, Some("a stop cut the write off".to_owned()))
            }
        };
        match (sent, error) {
            (0, Some(error)) => Written::NotSent(error),
            (0, None) => Written::NotSent("the host's stdin is closed".into()),
            (_, Some(error)) => Written::Lost(error),
            (sent, None) if sent < bytes.len() => {
                Written::Lost(format!("{sent} of {} bytes written", bytes.len()))
            }
            (_, None) => Written::Done,
        }
    }

    /// Close the host's stdin, which Pi takes as an orderly shutdown.
    pub async fn close_stdin(&self) {
        self.stdin.lock().await.take();
    }

    /// End a write in progress and close the host's stdin for good, for a stop whose grace
    /// has run out while a write the host doesn't read held the stdin: the write is
    /// answered as a lost one (not sent, when none of it went), and every later write as
    /// not sent.
    pub fn cut_off(&self) {
        self.cut.send_replace(true);
        // With no write in progress, nothing else would close it.
        if let Ok(mut stdin) = self.stdin.try_lock() {
            stdin.take();
        }
    }

    /// Whether the host's stdin is still open.
    #[allow(
        dead_code,
        reason = "Callers know stdin is open from the outcome of a write."
    )]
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
            log_line!("holder_question_cancelled: id={id}");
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

/// Read the host's stdout to its end, handing each line to `record`, cut to the length
/// that [`record_keep`] says.
pub(crate) async fn follow(stdout: std::process::ChildStdout, mut record: impl FnMut(String)) {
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
                let start = if line.is_empty() {
                    &available[..take]
                } else {
                    &line[..]
                };
                let room = record_keep(start).saturating_sub(line.len());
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
        // Longer than the holder keeps: its id and method come before the cut.
        assert_eq!(
            question_id(
                r#"{"type":"extension_ui_request","id":"long","method":"editor","prefill":"abc"#
            ),
            Some(serde_json::json!("long"))
        );
        assert_eq!(
            question_id(r#"{"type":"extension_ui_request","id":"q","method":"editor"]"#),
            None
        );
        assert_eq!(
            answer_id(r#"{"type":"extension_ui_response","id":7,"cancelled":true}"#),
            Some(serde_json::json!(7))
        );
        assert_eq!(answer_id(r#"{"type":"prompt","id":"thalamus-1"}"#), None);
    }

    /// A line longer than the holder keeps is cut to [`RECORD_KEEP`] bytes, and the lines
    /// around it come through whole. Pi's answer with its models has a longer limit.
    #[tokio::test]
    async fn a_long_line_is_cut_and_its_neighbours_kept() {
        let (reader, writer) = std::io::pipe().unwrap();
        let long = "x".repeat(RECORD_KEEP + 5000);
        let models = |length: usize| {
            let start = r#"{"id":"m-1","type":"response","command":"get_available_models","#;
            format!("{start}{}", "y".repeat(length - start.len()))
        };
        let listed = [models(2 * RECORD_KEEP), models(MODEL_LIST_KEEP + 5000)];
        let written = [long.clone(), listed[0].clone(), listed[1].clone()].join("\n");
        let feeder = std::thread::spawn(move || {
            use std::io::Write;
            let mut writer = writer;
            writeln!(writer, "first").unwrap();
            writeln!(writer, "{written}").unwrap();
            write!(writer, "last").unwrap();
        });
        #[cfg(unix)]
        let stdout: std::process::ChildStdout = std::os::fd::OwnedFd::from(reader).into();
        #[cfg(windows)]
        let stdout: std::process::ChildStdout =
            std::os::windows::io::OwnedHandle::from(reader).into();
        let mut lines = Vec::new();
        follow(stdout, |line| lines.push(line)).await;
        feeder.join().unwrap();
        assert_eq!(lines.len(), 5);
        assert_eq!(lines[0], "first");
        assert_eq!(lines[1].len(), RECORD_KEEP);
        assert!(lines[2] == listed[0], "the list came through whole");
        assert_eq!(lines[3].len(), MODEL_LIST_KEEP);
        assert_eq!(lines[4], "last");
    }
}
