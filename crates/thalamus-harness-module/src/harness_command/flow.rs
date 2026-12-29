//! What each subcommand asks the module, and what it prints meanwhile.

use std::{future::Future, io::Write, path::Path, pin::pin, time::Duration};

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::Instant;

use super::{
    pi,
    texts::{self, Asked},
    Failed, Service,
};
use crate::harness_ops::{INSTALL, REMOVE, STATUS};

const POLL: Duration = Duration::from_secs(1);
/// How long the module may stay silent during an install before the command gives up on it.
const SILENCE: Duration = Duration::from_secs(30);
/// When a command without a terminal says that it waits for a confirmation.
const PATIENCE: Duration = Duration::from_secs(3);

/// The members of a status row that this command reads. The samples in
/// `test-vectors/thalamus-harness-install-v1.6` show complete rows.
#[derive(Clone, Debug, Default, Deserialize)]
pub(super) struct Row {
    pub harness: String,
    pub state: String,
    pub source: Option<String>,
    pub path: Option<String>,
    pub version: Option<String>,
    pub label: Option<String>,
    /// The version that an update brings.
    pub newer_version: Option<String>,
    pub update_available: Option<bool>,
    #[serde(default)]
    pub waits_for_idle: bool,
    pub reason: Option<String>,
    pub reason_code: Option<String>,
    pub connection: Option<String>,
    pub download_bytes: Option<u64>,
    pub received_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    #[serde(default)]
    pub switched_off: bool,
}

/// Where a command writes. With `json`, `out` gets the module's replies and nothing else.
pub(super) struct Screen<'a> {
    pub out: &'a mut dyn Write,
    pub err: &'a mut dyn Write,
    /// `out` is a terminal, where a line can be written over.
    pub terminal: bool,
    pub json: bool,
    pub output_error: Option<std::io::Error>,
    /// Nobody types here: the command has no terminal to read from.
    pub unattended: bool,
}

impl Screen<'_> {
    fn line(&mut self, text: &str) {
        if !self.json {
            self.write(format_args!("{text}\n"));
        }
    }

    fn reply(&mut self, reply: &Value) {
        if self.json {
            self.write(format_args!("{reply}\n"));
        }
    }

    fn write(&mut self, text: std::fmt::Arguments<'_>) {
        if self.output_error.is_none() {
            self.output_error = self
                .out
                .write_all(text.to_string().as_bytes())
                .and_then(|()| self.out.flush())
                .err();
        }
    }

    pub(super) fn output_status(&mut self, status: i32) -> i32 {
        if let Some(error) = &self.output_error {
            let outcome = if status == 0 {
                "completed"
            } else {
                "ended unsuccessfully"
            };
            let output = if self.json { "JSON output" } else { "report" };
            self.problem(&format!(
                "harness: {outcome}, but couldn't write the {output}: {error}"
            ));
            return status.max(1);
        }
        status
    }

    pub(super) fn problem(&mut self, text: &str) {
        let _ = writeln!(self.err, "{text}");
    }

    /// Report a request that got no result, and answer the exit code.
    fn failed(&mut self, asked: Asked<'_>, why: &Failed) -> i32 {
        match why {
            Failed::Refused(body) if self.json => {
                self.reply(&serde_json::to_value(body).expect("a refusal encodes"));
                if self.output_error.is_some() {
                    self.problem(&texts::failed(asked, why));
                }
            }
            why => self.problem(&texts::failed(asked, why)),
        }
        1
    }
}

/// The rows of a `harness.status` reply.
fn rows(reply: &Value) -> Result<Vec<Row>, Failed> {
    Vec::deserialize(&reply["result"]["harnesses"]).map_err(|_| Failed::Lost)
}

/// The row an install or a removal answers with.
fn row(reply: &Value) -> Result<Row, Failed> {
    Row::deserialize(&reply["result"]).map_err(|_| Failed::Lost)
}

fn of(rows: Vec<Row>, harness: &str) -> Result<Row, Failed> {
    rows.into_iter()
        .find(|row| row.harness == harness)
        .ok_or(Failed::Lost)
}

/// Ask for something that the person has to confirm, and wait for the answer. In a terminal the
/// daemon asks there, so nothing may be written meanwhile. Without one the question comes up
/// elsewhere, or nowhere, and a silent command would look stuck.
async fn confirmed(
    service: &dyn Service,
    method: &str,
    params: Value,
    screen: &mut Screen<'_>,
) -> Result<Value, Failed> {
    let mut answer = pin!(service.call(method, params));
    if screen.unattended {
        tokio::select! {
            biased;
            answer = &mut answer => return answer,
            () = tokio::time::sleep(PATIENCE) => screen.problem(texts::WAITS_FOR_CONFIRMATION),
        }
    }
    answer.await
}

pub(super) async fn status(service: &dyn Service, screen: &mut Screen<'_>) -> i32 {
    let rows = match service.call(STATUS, json!({})).await {
        Ok(reply) => {
            screen.reply(&reply);
            rows(&reply)
        }
        Err(why) => Err(why),
    };
    match rows {
        Ok(rows) => {
            for row in &rows {
                screen.line(&texts::status_with_switch(row));
            }
            0
        }
        Err(why) => screen.failed(Asked::Status, &why),
    }
}

/// `interrupt` gives a future that ends when the person presses Ctrl-C. It is asked for only
/// once the install runs. Until the module's first answer the daemon may be asking for a
/// password in this same terminal, so nothing is written or read before it, and Ctrl-C ends
/// the program the ordinary way, which also withdraws the question.
pub(super) async fn install<F: Future<Output = ()>>(
    service: &dyn Service,
    harness: &str,
    screen: &mut Screen<'_>,
    interrupt: impl FnOnce() -> F,
) -> i32 {
    let asked = Asked::Install(harness);
    let params = json!({"harness": harness});
    let first = match confirmed(service, INSTALL, params, screen).await {
        Ok(reply) => {
            screen.reply(&reply);
            row(&reply)
        }
        Err(why) => Err(why),
    };
    let first = match first {
        Ok(first) => first,
        Err(why) => return screen.failed(asked, &why),
    };
    match first.state.as_str() {
        "ready" => {
            screen.line(&texts::already_installed(&first));
            say_switched_off(&first, screen);
            return 0;
        }
        "installing" => {}
        _ => return ended(&first, screen),
    }
    let mut interrupted = pin!(interrupt());
    let mut progress = Progress::default();
    progress.show(&first, screen);
    let last = tokio::select! {
        biased;
        () = &mut interrupted => {
            progress.clear(screen);
            let text = texts::left(harness);
            if screen.json { screen.problem(&text) } else { screen.line(&text) }
            return 1;
        }
        last = follow(service, &first, &mut progress, screen) => last,
    };
    progress.clear(screen);
    match last {
        Ok(last) => ended(&last, screen),
        // The install may well go on, whatever this last request ran into.
        Err(_) => {
            screen.problem(&texts::lost_sight(harness));
            1
        }
    }
}

/// Show the progress of the install that `first` belongs to until it is over.
async fn follow(
    service: &dyn Service,
    first: &Row,
    progress: &mut Progress,
    screen: &mut Screen<'_>,
) -> Result<Row, Failed> {
    let mut answered = Instant::now();
    let mut unchanged = false;
    loop {
        tokio::time::sleep(POLL).await;
        let row = match service.call(STATUS, json!({})).await {
            Ok(reply) => {
                screen.reply(&reply);
                of(rows(&reply)?, &first.harness)?
            }
            Err(why) if answered.elapsed() > SILENCE => return Err(why),
            Err(_) => continue,
        };
        answered = Instant::now();
        match row.state.as_str() {
            "installing" => progress.show(&row, screen),
            "failed" => return Ok(row),
            "ready" | "needs_update" if row.version != first.version => return Ok(row),
            // Newer sign-in plugins come with the same version of the program. That copy lies in
            // a folder of its own.
            "ready" if row.path != first.path => return Ok(row),
            // Setting up a person's own copy doesn't change its version, and it wasn't ready
            // before.
            "ready" if row.source.as_deref() == Some("person") => return Ok(row),
            // The row is as it was before the install. The module looks for the copy before
            // it looks at the install, so one that ends in between is seen like this once.
            // Seen twice, the install ended without a result: the module was restarted.
            _ if unchanged => {
                return Ok(Row {
                    state: STOPPED.into(),
                    ..row
                })
            }
            _ => {
                unchanged = true;
                continue;
            }
        }
        unchanged = false;
    }
}

/// A state of this command's own: the install is gone and left the program as it was.
const STOPPED: &str = "stopped";

fn say_switched_off(row: &Row, screen: &mut Screen<'_>) {
    if row.switched_off {
        screen.line(&texts::switched_off(row));
    }
}

fn ended(row: &Row, screen: &mut Screen<'_>) -> i32 {
    if row.state == "ready" {
        screen.line(&texts::installed(row));
        say_switched_off(row, screen);
        return 0;
    }
    // A JSON reader that got the row already has the failure details.
    if !screen.json || screen.output_error.is_some() {
        screen.problem(&texts::not_installed(row));
    }
    1
}

pub(super) async fn remove(service: &dyn Service, harness: &str, screen: &mut Screen<'_>) -> i32 {
    let asked = Asked::Remove(harness);
    // The removal's answer doesn't tell whether there was anything to remove, so a person's
    // command looks first, and doesn't have them confirm a removal of nothing. Pi's row can't
    // tell either: once the person's own Pi is gone it says `not_installed`, also while
    // CortexKit still keeps its copy and would take a new Pi for one that is set up.
    let mut before = None;
    if !screen.json {
        let found = match service.call(STATUS, json!({})).await {
            Ok(reply) => rows(&reply).and_then(|rows| of(rows, harness)),
            Err(why) => Err(why),
        };
        match found {
            Ok(row) if row.state == "not_installed" && harness != pi::PI => {
                screen.line(&texts::nothing_to_remove(harness));
                return 0;
            }
            Ok(row) => before = Some(row),
            Err(why) => return screen.failed(asked, &why),
        }
    }
    let params = json!({"harness": harness});
    let after = match confirmed(service, REMOVE, params, screen).await {
        Ok(reply) => {
            screen.reply(&reply);
            row(&reply)
        }
        Err(why) => Err(why),
    };
    match after {
        Ok(after) => {
            if let Some(before) = before {
                screen.line(&texts::removed(&before, &after));
            }
            0
        }
        Err(why) => screen.failed(asked, &why),
    }
}

/// The install's progress: one line written over in a terminal, else a line per quarter.
#[derive(Default)]
struct Progress {
    /// How many characters stand on the terminal's line.
    width: usize,
    /// The furthest step printed as a line of its own.
    step: Option<u64>,
}

impl Progress {
    fn show(&mut self, row: &Row, screen: &mut Screen<'_>) {
        if screen.json {
            return;
        }
        let text = texts::progress(row);
        if screen.terminal {
            // Spaces cover the rest of a longer line. An older Windows console doesn't know
            // the escape sequence that erases it.
            screen.write(format_args!("\r{text:<width$}", width = self.width));
            self.width = text.chars().count();
            return;
        }
        let received = row.received_bytes.unwrap_or(0);
        let step = row
            .total_bytes
            .filter(|total| *total > 0)
            .map_or(0, |total| received.min(total) * 4 / total);
        if self.step.is_none_or(|printed| printed < step) {
            self.step = Some(step);
            screen.line(&text);
        }
    }

    fn clear(&mut self, screen: &mut Screen<'_>) {
        if self.width > 0 {
            screen.write(format_args!("\r{:width$}\r", "", width = self.width));
            self.width = 0;
        }
    }
}

/// The sentence for a service that can't be reached at all.
pub(super) fn no_service(connection: Option<&Path>, screen: &mut Screen<'_>) -> i32 {
    screen.problem(&texts::no_service(connection));
    1
}
