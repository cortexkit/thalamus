use super::{Refusal, Runner};
use crate::{
    neutral::{pi, views::cut_through},
    runner::{
        compaction::map_numbered_rows, person_store::OpenCodeStore,
        store::harness_content::ContentLocator, SessionRecord,
    },
};
use cortexkit_role_compaction::{
    read::{Cursor, Entry},
    setup::ForkedFrom,
    view::{EditOp, InsertAt},
};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    time::SystemTime,
};

const ROWS: usize = 64;
const BYTES: usize = 4 << 20;

#[derive(Default)]
pub struct ForkComparison {
    pub proof: Option<ForkedFrom>,
    /// Bodies hydrated by successful page reads, including retries at a page boundary.
    pub rows: usize,
}

#[derive(PartialEq, Eq)]
struct PiFileStamp {
    bytes: u64,
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64),
}

impl PiFileStamp {
    fn read(path: &Path) -> Option<Self> {
        let file = std::fs::metadata(path).ok()?;
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Some(Self {
            bytes: file.len(),
            modified: file.modified().ok()?,
            #[cfg(unix)]
            identity: (file.dev(), file.ino()),
        })
    }
}

async fn pi_stamps(paths: [PathBuf; 2]) -> Option<[PiFileStamp; 2]> {
    tokio::task::spawn_blocking(move || {
        Some([PiFileStamp::read(&paths[0])?, PiFileStamp::read(&paths[1])?])
    })
    .await
    .ok()
    .flatten()
}

fn failed() -> Refusal {
    Refusal::transient("the personal fork's history could not be checked")
}

impl Runner {
    /// The imported starting number, not the latest number given to any part in the origin.
    pub async fn personal_fork_floor(&self, fork: &str, origin: &str) -> Result<(), Refusal> {
        if !self.is_personal()
            || self
                .newest_stored_mid(fork)
                .map_err(|_| failed())?
                .is_some()
        {
            return Ok(());
        }
        if let Some(compaction) = self.compaction() {
            let floor = compaction
                .sessions
                .views(origin)
                .map_err(|_| failed())?
                .import_tag_floor;
            compaction
                .sessions
                .personal_fork_floor(fork, floor)
                .await
                .map_err(|_| failed())?;
        }
        Ok(())
    }

    pub async fn personal_fork_state(
        &self,
        fork: &str,
        origin: Option<ForkedFrom>,
        copied_marker: bool,
    ) -> Result<(), Refusal> {
        if let Some(compaction) = self.compaction().filter(|_| self.is_personal()) {
            compaction
                .sessions
                .personal_fork(fork, origin, copied_marker)
                .await
                .map_err(|_| failed())?;
        }
        Ok(())
    }

    /// Walk positions from the two indexes, taking their served bodies from the hosts on demand.
    /// The provider cannot reuse anything after its last cut or edit. Neither chat's request
    /// window is used here: it can omit the very prefix that the provider could reuse.
    pub async fn personal_fork_prefix(
        &self,
        fork: &str,
        origin: &str,
        boundary: Option<(&str, bool)>,
    ) -> Result<ForkComparison, Refusal> {
        let Some(compaction) = self.compaction().filter(|_| self.is_personal()) else {
            return Ok(ForkComparison::default());
        };
        let (Some(copy), Some(source)) = (self.session(fork)?, self.session(origin)?) else {
            return Ok(ForkComparison::default());
        };
        if copy.harness != source.harness || fork == origin {
            return Ok(ForkComparison::default());
        }
        let pi = if let (
            Some(ContentLocator::Pi {
                file: fork_file, ..
            }),
            Some(ContentLocator::Pi {
                file: origin_file, ..
            }),
        ) = (&copy.content, &source.content)
        {
            let paths = [fork_file.clone(), origin_file.clone()];
            let Some(stamps) = pi_stamps(paths.clone()).await else {
                return Ok(ForkComparison::default());
            };
            // A Pi journal has only one native session ID. A second registration that
            // resolves to that file cannot prove a distinct origin by reading it again.
            if fork_file == origin_file {
                return Ok(ForkComparison::default());
            }
            #[cfg(unix)]
            if stamps[0].identity == stamps[1].identity {
                return Ok(ForkComparison::default());
            }
            Some((paths, stamps))
        } else {
            None
        };
        if let Some(ContentLocator::PersonOpencode2 {
            database,
            blobs,
            session,
        }) = source.content.clone()
        {
            let present = tokio::task::spawn_blocking(move || {
                OpenCodeStore::open_with_blob_directory(&database, &blobs)?
                    .chat(session)
                    .info()
            })
            .await
            .map_err(|_| failed())?
            .ok()
            .flatten()
            .is_some();
            if !present {
                return Ok(ForkComparison::default());
            }
        }
        let views = compaction.sessions.views(origin).map_err(|_| failed())?;
        let (first, end) = self
            .store
            .read(origin, |tx| {
                let catalog = tx.entry_catalog(&source.lineage)?;
                let ordinal = |id| tx.entry_ordinal(&source.lineage, id);
                let mut end = catalog.first_ordinal;
                for view in views.applied.iter().chain(views.pending.iter()) {
                    if let Some(cut) = cut_through(view) {
                        end = end.max(ordinal(cut)?.map_or(0, |at| at + 1));
                    }
                    for edit in &view.edits {
                        let through = match &edit.op {
                            EditOp::Drop { mid, .. } | EditOp::Replace { mid, .. } => {
                                ordinal(mid)?.map(|at| at + 1)
                            }
                            EditOp::Insert {
                                at: InsertAt::Before(mid),
                                ..
                            } => ordinal(mid)?,
                            _ => None,
                        };
                        end = end.max(through.unwrap_or_default());
                    }
                }
                if let Some((mid, inclusive)) = boundary {
                    if let Some(at) = ordinal(mid)? {
                        end = end.min(at + u64::from(inclusive));
                    }
                }
                Ok((catalog.first_ordinal, end.min(catalog.end)))
            })
            .map_err(|_| failed())?;
        // A move can leave old messages in an archive rather than the origin's app store.
        // Without matching first positions the two live indexes cannot prove a common prefix.
        let copy_catalog = self
            .store
            .read(fork, |tx| tx.entry_catalog(&copy.lineage))
            .map_err(|_| failed())?;
        let end = end.min(copy_catalog.end);
        if first != copy_catalog.first_ordinal || first >= end {
            return Ok(ForkComparison::default());
        }
        let copy_floor = compaction
            .sessions
            .views(fork)
            .map_err(|_| failed())?
            .import_tag_floor;
        if copy_floor.unwrap_or(0) != views.import_tag_floor.unwrap_or(0) {
            return Ok(ForkComparison::default());
        }
        let (mut at, mut high) = (first, copy_floor.unwrap_or(0));
        let mut comparison = ForkComparison::default();
        let mut page_limit = ROWS;
        'pages: while at < end {
            let count = (end - at).min(page_limit as u64) as usize;
            let got = tokio::join!(
                self.personal_fork_page(fork, &copy, at, count, high),
                self.personal_fork_page(origin, &source, at, count, high),
            );
            comparison.rows +=
                got.0.as_ref().map_or(0, Vec::len) + got.1.as_ref().map_or(0, Vec::len);
            let (Ok(left), Ok(right)) = got else {
                // An undo can remove a stored body from the middle of a page. Keep proving
                // earlier positions in smaller pages, but stop at the unreadable entry.
                if count == 1 {
                    break;
                }
                page_limit = count / 2;
                continue;
            };
            page_limit = ROWS;
            let start = at;
            for ((fork_entry, fork_finished), (origin_entry, origin_finished)) in
                left.into_iter().zip(right)
            {
                if !fork_finished || !origin_finished {
                    // A page may end halfway through a Pi tool exchange. Try the assistant
                    // again at the head of the next page, where more of its results can fit.
                    break;
                }
                if at != fork_entry.ordinal || !same(&fork_entry, &origin_entry) {
                    break 'pages;
                }
                high = fork_entry
                    .parts
                    .iter()
                    .filter_map(|part| part.tag)
                    .max()
                    .unwrap_or(high);
                comparison.proof = Some(ForkedFrom::new(
                    &source.harness,
                    &source.session,
                    Cursor::new(fork_entry.ordinal, fork_entry.mid, fork_entry.digest),
                    origin_entry.mid,
                ));
                at += 1;
            }
            if at == start {
                break;
            }
        }
        if comparison.proof.is_some() {
            let current = |reference, previous: &SessionRecord| {
                self.session(reference).is_ok_and(|session| {
                    session.is_some_and(|session| {
                        session.lineage == previous.lineage
                            && session.history_version == previous.history_version
                    })
                })
            };
            if !current(fork, &copy) || !current(origin, &source) {
                comparison.proof = None;
            }
            if let Some((paths, before)) = pi {
                if pi_stamps(paths).await.as_ref() != Some(&before) {
                    comparison.proof = None;
                }
            }
        }
        Ok(comparison)
    }

    async fn personal_fork_page(
        &self,
        reference: &str,
        session: &SessionRecord,
        start: u64,
        count: usize,
        checkpoint: u64,
    ) -> Result<Vec<(Entry, bool)>, Refusal> {
        // A body cached for a previous request can outlive a native undo. Fresh,
        // bounded reads are necessary to prove that both hosts still hold each row.
        let (_, page) = self
            .store
            .entries_later(reference, false, |tx| {
                let page = tx.entry_page_index(&session.lineage, start, count, BYTES)?;
                Ok(((), page.entries))
            })
            .await
            .map_err(|_| failed())?;
        let rows = page
            .into_iter()
            .map(|row| serde_json::from_str::<Value>(&row.raw))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| failed())?;
        // Request attribution doesn't affect the entry digest and would take the
        // origin's compaction lock to record observations belonging to the origin.
        let known = self
            .compaction_known_for(reference, session, &rows, false)
            .await?;
        let results = pi::results(&rows);
        let (entries, _) = map_numbered_rows(&session.harness, &rows, &known, start, checkpoint)
            .map_err(|_| failed())?;
        // The index and mapper must agree on every position, including entries with no parts.
        if rows.len() != entries.len() {
            return Err(failed());
        }
        Ok(entries
            .into_iter()
            .zip(rows.iter())
            .map(|(entry, row)| {
                let finished = if session.harness == "pi" {
                    row["message"]["content"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|part| part["type"] == "toolCall")
                        .all(|part| {
                            part["id"]
                                .as_str()
                                .is_some_and(|id| results.contains_key(&(entry.mid.as_str(), id)))
                        })
                } else {
                    !matches!(row["type"].as_str(), Some("assistant" | "shell"))
                        || row["time"]["completed"].is_number()
                };
                (entry, finished)
            })
            .collect())
    }
}

fn same(fork: &Entry, origin: &Entry) -> bool {
    // The wire entry digest covers the role, part IDs, numbers and bodies, but not the
    // message ID. The separate storage digest only authenticates each fetched row.
    fork.ordinal == origin.ordinal
        && fork.digest == origin.digest
        && fork.parts.len() == origin.parts.len()
        && fork
            .parts
            .iter()
            .zip(&origin.parts)
            .all(|(left, right)| left.id == right.id && left.tag == right.tag)
}
