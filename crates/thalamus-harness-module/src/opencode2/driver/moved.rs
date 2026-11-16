//! A moved session's history taken in from its rows file ([`crate::moved_rows`]) instead
//! of from the server.
//!
//! A pass over a session the runner stores nothing of lists the session from the server,
//! newest first, until it meets a stored message: for a session moved in with a long
//! history, that is the whole session, read from the shared server and held in memory at
//! once. When the move left the session's rows in a file, the pass takes the file in
//! first, a batch at a time through the intake a server read goes through, so what is
//! stored is what a server intake of the same rows stores, and memory holds one batch.
//! Then the pass goes on as always, and its list stops at the file's last message.
//!
//! The file is checked against the server first, with bounded reads: the server's newest
//! page, and [`SAMPLES`] lines read by id, spread evenly over the file. A file the server
//! disagrees with is refused: nothing is stored, the pass fails, the session is named on
//! health, and the session is never listed whole instead. A pass checks a refused file
//! again at most once every [`RECHECK`], since an operator may have replaced it.
//!
//! A module that stops in the middle finds the file's first lines stored at its next
//! pass. The file is ordered and intake stores its lines in order, so the runner's newest
//! stored message names the line to go on after, and the pass resumes there after the
//! same check.

use super::{after_intake, handing_failure, settle_replies, store_rows, Driver, Failure};
use crate::moved_rows::{self, Lines};
use crate::runner::Runner;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thalamus_harness_opencode::v2::Client;

/// Lines of the file handed to the runner per batch. Each batch is stored in one
/// transaction on the store's single writer, which every session shares, so other
/// sessions' writes wait for it: no write of this intake may hold the writer longer than
/// 250 ms. Batches of 500 rows of a realistic session held it up to 505 ms; 200 keeps
/// each write well under the bound.
pub(crate) const BATCH: usize = 200;

/// Lines of the file read back from the server by id before the file is taken in.
pub(crate) const SAMPLES: usize = 32;

/// How long a refused file waits before a pass checks it again.
pub(crate) const RECHECK: Duration = Duration::from_secs(60);

/// For tests: keyed by the session's `session_ref`, the number of batches after which
/// that session's file intake stops for good, as a module that stops in the middle of
/// one leaves it.
#[cfg(test)]
pub(crate) static STOP_AFTER: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, usize>>,
> = std::sync::LazyLock::new(Default::default);

/// What a pass refused a session's rows file for, kept until a later check passes or
/// the file is gone.
#[derive(Clone, Debug)]
pub(super) struct Refused {
    at: Instant,
    /// The first line found to differ, by message id.
    pub(super) message: String,
    failure: Failure,
}

/// What [`take_lines`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Intake {
    /// Lines read from the file.
    pub lines: usize,
    /// Batches handed to the runner.
    pub batches: usize,
    /// Whether any message was stored.
    pub wrote: bool,
    /// The most rows and replies the intake held at once: one batch's, however long the
    /// file is.
    pub kept_most: usize,
}

/// Why a file was refused: `detail` names what differs, `message` the line.
fn refusal(detail: String, message: &str) -> Failure {
    Failure::Ingest {
        detail: format!("moved_rows_refused: {detail}"),
        at: Some(message.to_owned()),
    }
}

/// Run blocking file work off the async threads.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| error.to_string())?
}

/// Take the lines of the rows file at `path` in, from line index `start` on, a
/// [`BATCH`] at a time, through the intake a server read goes through ([`store_rows`] and
/// the reply work after each batch). Nothing of a batch is kept once it is stored. No
/// session lock or store write is held while the file is read, and other tasks run
/// between batches. Stops at an unfinished reply, as a server intake does, which must be
/// the file's `last` line.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn take_lines(
    runner: &Arc<Runner>,
    reference: &str,
    lineage: &str,
    path: &Path,
    start: usize,
    last: &str,
    read_at: crate::runner::DispatchMark,
    land: &impl Fn(&str, &str) -> Result<(), crate::Error>,
) -> Result<Intake, Failure> {
    let unreadable = |error: String| Failure::Ingest {
        detail: format!("moved_rows_unreadable: {error}"),
        at: None,
    };
    let opened = path.to_owned();
    let mut lines = blocking(move || {
        let mut lines = Lines::open(&opened)?;
        lines.skip(start)?;
        Ok(lines)
    })
    .await
    .map_err(unreadable)?;
    let mut intake = Intake::default();
    loop {
        let (back, rows) = blocking(move || {
            let rows = lines.next_rows(BATCH)?;
            Ok((lines, rows))
        })
        .await
        .map_err(unreadable)?;
        lines = back;
        if rows.is_empty() {
            break;
        }
        intake.lines += rows.len();
        let oldest = rows
            .first()
            .and_then(|row| row["id"].as_str())
            .map(str::to_owned);
        let held = rows.len();
        let stored = store_rows(
            runner,
            reference,
            lineage,
            rows,
            read_at,
            land,
            Some(last),
            true,
            None,
        )
        .await
        .map_err(|error| handing_failure(error.to_string(), oldest))?;
        intake.kept_most = intake.kept_most.max(held + stored.replies.len());
        intake.batches += 1;
        intake.wrote |= stored.wrote;
        settle_replies(runner, reference, &stored.replies).await;
        if stored.stopped_at.is_some() {
            // A server intake stops at an unfinished reply and takes the rest in once it
            // is finished. In a moved history only the newest message can still finish,
            // so only it stops the file (`store_rows` stores older unfinished replies as
            // abandoned). The same pass then lists the session's newest messages from the
            // server, as for any session, and that takes the reply in once it has finished.
            break;
        }
        // Other sessions' work runs between batches.
        tokio::task::yield_now().await;
        #[cfg(test)]
        {
            let stop = {
                let mut stops = STOP_AFTER.lock().unwrap();
                let stop = stops.get(reference) == Some(&intake.batches);
                if stop {
                    stops.remove(reference);
                }
                stop
            };
            if stop {
                std::future::pending::<()>().await;
            }
        }
    }
    Ok(intake)
}

impl Driver {
    /// Take `native`'s rows file in, when one waits and the runner stores nothing of the
    /// session yet or stores the file's first lines (`newest_held` is one of them).
    /// Answers `None` when no file applies, and the pass goes on as always; else the
    /// server's newest page the check read, with its cursors, which the pass reads as its
    /// own first page. A refused file fails the pass.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn moved_rows(
        &self,
        runner: &Arc<Runner>,
        client: &Client,
        native: &str,
        reference: &str,
        lineage: &str,
        newest_held: Option<&str>,
        read_at: crate::runner::DispatchMark,
    ) -> Result<Option<(Vec<Value>, Value)>, Failure> {
        let dir = moved_rows::folder(&self.host.data_root);
        let path = match moved_rows::waiting(&dir, native) {
            Ok(Some(path)) => path,
            Ok(None) => {
                self.refused.lock().unwrap().remove(native);
                return Ok(None);
            }
            Err(error) => {
                return Err(Failure::Ingest {
                    detail: format!("moved_rows_unreadable: {error}"),
                    at: None,
                })
            }
        };
        if let Some(refused) = self.refused.lock().unwrap().get(native) {
            if refused.at.elapsed() < RECHECK {
                return Err(refused.failure.clone());
            }
        }
        match self.check_rows(client, native, &path, newest_held).await? {
            Ok(checked) => {
                self.refused.lock().unwrap().remove(native);
                self.take_checked(
                    runner, native, reference, lineage, &dir, &path, checked, read_at,
                )
                .await
                .map(Some)
            }
            Err((detail, message)) => {
                tracing::error!(target: "opencode2", session = %native, reference = %reference,
                    differs = %message, reason = %detail,
                    "a moved session's rows file disagrees with the server; nothing of it is taken in, and the session isn't read from the server instead");
                let failure = refusal(detail, &message);
                self.refused.lock().unwrap().insert(
                    native.to_owned(),
                    Refused {
                        at: Instant::now(),
                        message,
                        failure: failure.clone(),
                    },
                );
                Err(failure)
            }
        }
    }

    /// Check `native`'s rows file at `path` against the server. The outer error is a
    /// failure to read either; the inner one what differs and at which message.
    async fn check_rows(
        &self,
        client: &Client,
        native: &str,
        path: &Path,
        newest_held: Option<&str>,
    ) -> Result<Result<Checked, (String, String)>, Failure> {
        let unreadable = |error: String| Failure::Ingest {
            detail: format!("moved_rows_unreadable: {error}"),
            at: None,
        };
        let page = client
            .messages(native, "desc", None, super::FIRST_PAGE)
            .await
            .map_err(|error| Failure::Read(error.to_string()))?;
        let page_ids: HashSet<String> = page
            .0
            .iter()
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect();
        let surveyed = path.to_owned();
        let held = newest_held.map(str::to_owned);
        let survey = blocking(move || moved_rows::survey(&surveyed, held.as_deref(), &page_ids))
            .await
            .map_err(unreadable)?;
        let start = match (newest_held, survey.held_at) {
            (None, _) => 0,
            (Some(_), Some(at)) => at + 1,
            // The runner stores a message the file doesn't hold, so the file doesn't
            // continue what is stored, and taking it in would store a second history.
            (Some(held), None) => {
                return Ok(Err((
                    "the runner already stores a message the file doesn't hold".into(),
                    held.to_owned(),
                )))
            }
        };
        let at: BTreeSet<usize> = moved_rows::sample(survey.lines, SAMPLES)
            .into_iter()
            .collect();
        let sampled = path.to_owned();
        let samples = blocking(move || moved_rows::lines_at(&sampled, &at))
            .await
            .map_err(unreadable)?;
        let last = samples
            .last()
            .map(|(_, id, _)| id.clone())
            .unwrap_or_default();
        // Every line checked, in file order, with the server's row when the newest page
        // holds it already.
        let served: BTreeMap<&str, &Value> = page
            .0
            .iter()
            .filter_map(|row| Some((row["id"].as_str()?, row)))
            .collect();
        let mut lines: BTreeMap<usize, (String, String)> = samples
            .into_iter()
            .map(|(index, id, digest)| (index, (id, digest)))
            .collect();
        for (id, (index, digest)) in survey.found {
            lines.insert(index, (id, digest));
        }
        for (id, digest) in lines.values() {
            let fetched;
            let row = match served.get(id.as_str()) {
                Some(row) => *row,
                None => match client
                    .message(native, id)
                    .await
                    .map_err(|error| Failure::Read(error.to_string()))?
                {
                    Some(row) => {
                        fetched = row;
                        &fetched
                    }
                    None => {
                        return Ok(Err((
                            "the server doesn't hold a message of the file".into(),
                            id.clone(),
                        )))
                    }
                },
            };
            if crate::runner::store::transcript::digest(row) != *digest {
                return Ok(Err((
                    "the server serves a message of the file differently".into(),
                    id.clone(),
                )));
            }
        }
        Ok(Ok(Checked {
            page,
            start,
            lines: survey.lines,
            last,
        }))
    }

    /// Take in the checked rows file at `path` and mark it taken.
    #[allow(clippy::too_many_arguments)]
    async fn take_checked(
        &self,
        runner: &Arc<Runner>,
        native: &str,
        reference: &str,
        lineage: &str,
        dir: &Path,
        path: &Path,
        checked: Checked,
        read_at: crate::runner::DispatchMark,
    ) -> Result<(Vec<Value>, Value), Failure> {
        let started = Instant::now();
        tracing::info!(target: "opencode2", session = %native, reference = %reference,
            lines = checked.lines, from_line = checked.start,
            "a moved session's history is taken in from its rows file");
        let watch = crate::runner::store::WriteWatch::new(reference);
        let host = self.host.clone();
        let intake = take_lines(
            runner,
            reference,
            lineage,
            path,
            checked.start,
            &checked.last,
            read_at,
            &|id, mid| host.land(id, mid),
        )
        .await?;
        after_intake(runner, reference, intake.wrote).await;
        let taken = moved_rows::mark_taken(dir, native).map_err(|error| Failure::Ingest {
            detail: format!("moved_rows_unreadable: {error}"),
            at: None,
        })?;
        tracing::info!(target: "opencode2", session = %native, reference = %reference,
            lines = intake.lines, batches = intake.batches,
            ms = started.elapsed().as_millis() as u64,
            longest_write_ms = watch.longest().as_millis() as u64,
            file = %taken.display(),
            "a moved session's history was taken in from its rows file");
        Ok(checked.page)
    }

    /// The sessions whose rows file a pass refused, each with the first message found to
    /// differ.
    pub(crate) fn moved_rows_refused(&self) -> Vec<(String, String)> {
        self.refused
            .lock()
            .unwrap()
            .iter()
            .map(|(native, refused)| (native.clone(), refused.message.clone()))
            .collect()
    }
}

/// A rows file the server agrees with.
struct Checked {
    /// The server's newest page, with its cursors.
    page: (Vec<Value>, Value),
    /// The line to start at: after the newest one the runner stores.
    start: usize,
    lines: usize,
    /// The file's last line's id.
    last: String,
}
