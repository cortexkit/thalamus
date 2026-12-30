//! Reconciling restored sessions with the history of their held hosts.
//!
//! When a start finds its store restored from an older copy while a held host outlived the
//! restart, the host's history may be ahead of the store, behind it, or on another line.
//! Each such session is gated until it is reconciled: its host's message ids are read
//! newest first, in bounded pages, until the first id the store holds or until the host's
//! history ends. Then:
//! - **in sync**: the host's newest message is the store's newest;
//! - **ahead**: the store's newest is found further back, so the host's newer messages are
//!   caught up as any observation does;
//! - **behind**: the host's newest message is an older one the store holds (an undo after
//!   the copy was taken), which the undo truncation path handles;
//! - **diverged**: none of that, so the session continues on a fresh history line through
//!   the restore plumbing (`Runner::continue_after_restore`).
//!
//! In sync, ahead and behind keep the session's history line; only a divergence moves it.

use super::{Error, Refusal, Runner, SessionRecord};
use crate::high_water::runner_state::{Lost, LostSession};

/// How a held session's history on its host stands against the restored store's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Standing {
    InSync,
    /// The host holds these messages after the store's newest, oldest first.
    Ahead(Vec<String>),
    Behind,
    Diverged,
}

/// What the reconcile read: the standing, how many host ids it read, and the ids it read
/// that the store doesn't hold, oldest first: the host's messages after the store's newest
/// one it found (for ahead, the same ids), or, for a diverged session, after the store's
/// last message it found. `boundary` is the id of the message the store holds that the
/// reading stopped at: the store's newest when in sync or ahead, the host's newest when
/// behind, the last message both share when diverged, and `None` when the reading found
/// none of the store's messages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reconciled {
    pub standing: Standing,
    pub read: usize,
    pub unstored: Vec<String>,
    pub boundary: Option<String>,
}

/// One page of a host's history, newest first: its message ids, and the cursor the next
/// (older) page is read from, `None` when this page reached the session's first message.
pub type HistoryPage = (Vec<String>, Option<String>);

/// Reconcile a session whose store holds message ids for which `stored` answers, the
/// newest of them `store_newest` (`None` when the store holds none), against its host's
/// history, read by `page`: given the cursor the previous page gave (`None` for the newest
/// page), the next page ([`HistoryPage`]).
///
/// Reading stops as soon as the standing is known: at the store's newest id (in sync or
/// ahead), or at the first id the store holds that isn't its newest (behind when it is the
/// host's newest, diverged otherwise). A host history that ends first is diverged, unless
/// the store holds nothing, when all of it is ahead.
pub async fn reconcile<E, F, Fut>(
    store_newest: Option<&str>,
    stored: impl Fn(&str) -> Result<bool, E>,
    mut page: F,
) -> Result<Reconciled, E>
where
    F: FnMut(Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<HistoryPage, E>>,
{
    let mut read = 0;
    let mut newer = Vec::new();
    let mut cursor: Option<String> = None;
    let done = |standing: Standing, read: usize, mut newer: Vec<String>, boundary| {
        newer.reverse();
        Reconciled {
            standing,
            read,
            unstored: newer,
            boundary,
        }
    };
    loop {
        let (ids, next) = page(cursor.take()).await?;
        let ended = next.is_none() || ids.is_empty();
        for id in ids {
            read += 1;
            if Some(id.as_str()) == store_newest {
                let standing = if newer.is_empty() {
                    Standing::InSync
                } else {
                    Standing::Ahead(newer.iter().rev().cloned().collect())
                };
                return Ok(done(standing, read, newer, Some(id)));
            }
            if store_newest.is_some() && stored(&id)? {
                let standing = if newer.is_empty() {
                    Standing::Behind
                } else {
                    Standing::Diverged
                };
                return Ok(done(standing, read, newer, Some(id)));
            }
            newer.push(id);
        }
        cursor = next;
        if ended {
            let standing = match store_newest {
                None if newer.is_empty() => Standing::InSync,
                None => Standing::Ahead(newer.iter().rev().cloned().collect()),
                Some(_) => Standing::Diverged,
            };
            return Ok(done(standing, read, newer, None));
        }
    }
}

/// A session of a restored store whose repair waits for its host's history
/// ([`Runner::restore_lost`]).
#[derive(Clone, Debug)]
pub(crate) struct Pending {
    pub lost: LostSession,
    /// Why the host's history couldn't be read the last time the repair tried, if it
    /// couldn't: health names the session with it.
    pub unreadable: Option<String>,
}

impl Runner {
    /// The transition for a session of a restored store, run at every open
    /// ([`crate::high_water::runner_state::settle_lost_sessions`]). A live session that may
    /// run on a host its holder kept across the restart ([`super::host::Host::may_be_held`])
    /// waits: the start adopts its host only later, and only the host's history says
    /// whether the session needs a new history line. Its recovery repairs it before anything
    /// else acts on it ([`Runner::repair_restored`]), and every operation on the session
    /// waits for that recovery. The high-water listing keeps it listed meanwhile, so a start
    /// that stops first finds it again. Any other session moves to a new history line at
    /// once, as every session of a restored store did before
    /// ([`Runner::continue_after_restore`]).
    pub(crate) fn restore_lost(&self, lost: &LostSession) -> Result<Lost, Error> {
        let session = self.session(&lost.session).map_err(|e| e.message)?;
        let held = session.as_ref().is_some_and(|session| {
            session.expired_at.is_none()
                && session.ended_reason.is_none()
                && session.host.is_some()
                && self
                    .host_for(session)
                    .is_ok_and(|host| host.may_be_held(session.content.as_ref()))
        });
        // A session frozen for a move refuses every write until the move ends, so its repair
        // waits for its recovery after the thaw, as a held session's waits for its host.
        if held || self.store.cuts.gate.check_intake(&lost.session).is_err() {
            self.restore_pending.lock().unwrap().insert(
                lost.session.clone(),
                Pending {
                    lost: lost.clone(),
                    unreadable: None,
                },
            );
            return Ok(Lost::Deferred);
        }
        self.continue_after_restore(lost)?;
        Ok(Lost::Settled)
    }

    /// Finish the recovery of a session [`Runner::continue_after_restore`] moved to a new
    /// history line, once an operation has its host running: take in what the host holds
    /// beyond the store, look at the host once, and only then clear the mark. The caller
    /// has numbered and sent nothing yet. Every operation that finds the mark on a running
    /// host does this itself, also when another one started the host and is still at it, so
    /// none of them overtakes the recovery.
    ///
    /// While the session waits for its startup recovery, that does all of this.
    pub(super) async fn finish_restore_recovery(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Refusal> {
        let waits = |session: &SessionRecord| {
            session.restore_recovery
                && !session.parked
                && session.ended_reason.is_none()
                && session.expired_at.is_none()
        };
        let mut attempts = 0;
        while waits(session) && self.recovery_ready(reference).is_ok() {
            attempts += 1;
            let read = self.read_host_after_restore(reference, guard).await;
            *session = self.session(reference)?.ok_or_else(|| {
                Refusal::transient("session vanished while its host was read again")
            })?;
            // Another operation can have finished the recovery while the host was read.
            if !waits(session) {
                return Ok(());
            }
            match read {
                Ok(()) => {
                    self.store
                        .write(reference, |tx| tx.clear_restore_recovery())?;
                    session.restore_recovery = false;
                }
                // What the host reported changed the session: look at it as it is now.
                Err(error) if super::io_phase::stale(&error) && attempts < 3 => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// The session has no unfinished run or message here: one that had was recovered at the
    /// start. So this is an ordinary observation, which leaves alone a run that another
    /// operation starts meanwhile.
    async fn read_host_after_restore(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        self.session_io_host(reference, guard, self.catch_up(reference))
            .await?;
        // Boxed: this runs inside every operation that can start a host, also inside a send,
        // which holds the send gate. It starts no turn, so it needs none.
        let look = Box::pin(self.observe_inner(reference, false, guard, false));
        super::follows_folder::NO_FOLDER_STARTS
            .scope((), look)
            .await
            .map(drop)
    }

    /// Recover the session `reference` if it is still marked after the repair of a restored
    /// store, for an operation that reads or copies it without starting its host: a side
    /// question, or a move to another harness or computer. A session that a move already
    /// holds takes no writes, so it stays as it is. So does one whose harness can't run on
    /// this computer: waiting would keep a person from taking the chat to a harness that can.
    pub(super) async fn recover_restored(&self, reference: &str) -> Result<(), Refusal> {
        let marked = self.session(reference)?.filter(|session| {
            session.restore_recovery
                && session.ended_reason.is_none()
                && session.expired_at.is_none()
        });
        let Some(session) = marked else {
            return Ok(());
        };
        if self.store.cuts.gate.check(reference).is_err() {
            return Ok(());
        }
        let missing = match self.host_for(&session) {
            Err(_) => true,
            Ok(host) => match host.program_refusal(Some(&session.key)) {
                Some(check) => check.await.is_some_and(|why| {
                    !matches!(why, super::program_refusal::NoProgram::NoAnswer(_))
                }),
                None => false,
            },
        };
        if !missing {
            self.awaken(reference).await?;
        }
        Ok(())
    }

    /// Whether session `session_ref` of a restored store still waits for its repair.
    pub fn restore_waits(&self, session_ref: &str) -> bool {
        self.restore_pending
            .lock()
            .unwrap()
            .contains_key(session_ref)
    }

    /// Why health is degraded by sessions of a restored store whose host's history couldn't
    /// be read yet: each stays gated until it can be, and is named here meanwhile. `None`
    /// while there is none.
    pub fn restore_unreadable_reason(&self) -> Option<String> {
        self.restore_unreadable_health().map(|(detail, _)| detail)
    }

    /// The detail and the number of affected chats from the same observation.
    pub fn restore_unreadable_health(&self) -> Option<(String, usize)> {
        let named: Vec<String> = self
            .restore_pending
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(session_ref, pending)| {
                Some(format!("{session_ref} ({})", pending.unreadable.as_ref()?))
            })
            .collect();
        (!named.is_empty()).then(|| {
            let detail = format!(
                "sessions of the restored store wait until their held host's history can be read: {}",
                named.join("; ")
            );
            (detail, named.len())
        })
    }

    /// Repair session `session_ref` of a restored store if it waits for that
    /// ([`Runner::restore_lost`]). Its recovery runs this first, releasing the session's
    /// lock while reading the host and checking the snapshot before using that history.
    ///
    /// On a host its holder keeps, the session is checked against the host's history
    /// ([`reconcile`]). In sync, ahead or behind, it keeps its history line: the
    /// observation that follows takes in what the host holds beyond the store, or cuts what
    /// the host no longer holds, as for any session. Only a diverged session moves to a new
    /// history line. On any other host (a Pi the person runs, or a host not adopted after
    /// all) the session moves to a new history line as before. A history that can't be read
    /// leaves the session waiting and fails its recovery, which is tried again, so every
    /// operation on the session keeps waiting.
    ///
    /// Answers the session's record as it stands after the repair.
    pub(super) async fn repair_restored(
        &self,
        session_ref: &str,
        session: SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<SessionRecord, Error> {
        let Some(pending) = self
            .restore_pending
            .lock()
            .unwrap()
            .get(session_ref)
            .cloned()
        else {
            return Ok(session);
        };
        let host = self.host_for(&session)?.clone();
        let native = session.host.as_ref().map(|host| host.id.0.clone());
        // The host's messages the store doesn't hold, and the newest reply of the model's it
        // does hold while one of its calls may still wait to run: a call in one of them may
        // have been sent before the restore, so it is never sent again
        // (`store::restore_calls`).
        let mut before_restore = Vec::new();
        let diverged = match native {
            Some(native) if host.holder_managed(session.content.as_ref()) => {
                let newest = self.newest_stored_mid(session_ref)?;
                let reconciled = self
                    .session_io(
                        session_ref,
                        guard,
                        reconcile(
                            newest.as_deref(),
                            |mid| {
                                self.message_stored(session_ref, mid)
                                    .map_err(|error| error.to_string())
                            },
                            |cursor| host.history_ids(&native, session.content.as_ref(), cursor),
                        ),
                    )
                    .await?;
                match reconciled {
                    Ok(Reconciled {
                        standing,
                        read,
                        unstored,
                        boundary,
                    }) => {
                        tracing::info!(target: "runner", session_ref, ?standing, read,
                            "a session of the restored store was checked against its held host's history");
                        before_restore = unstored;
                        let diverged = standing == Standing::Diverged;
                        if let Some(boundary) = boundary.filter(|_| !diverged) {
                            before_restore.extend(
                                self.restore_frontier(session_ref, &session, &boundary, guard)
                                    .await?,
                            );
                        }
                        diverged
                    }
                    Err(reason) => {
                        if let Some(pending) =
                            self.restore_pending.lock().unwrap().get_mut(session_ref)
                        {
                            pending.unreadable = Some(reason.clone());
                        }
                        tracing::warn!(target: "runner", session_ref, %reason,
                            "a session of the restored store waits until its held host's history can be read");
                        return Err(super::recovery::Failure::transient(
                            "restore_history_unreadable",
                        )
                        .into());
                    }
                }
            }
            _ => true,
        };
        if diverged {
            self.continue_after_restore(&pending.lost)?;
        }
        self.store.settle_restored(&pending.lost, &before_restore)?;
        self.restore_pending.lock().unwrap().remove(session_ref);
        Ok(self
            .session(session_ref)
            .map_err(|e| e.message)?
            .unwrap_or(session))
    }

    /// The stored message of the model's whose calls may still wait to run, when a held
    /// session keeps its history line after a restore: the newest reply of the model's the
    /// store holds at or before `boundary`, the message where the reconcile found host and
    /// store to agree, when it holds tool calls. A backup taken after that reply was stored
    /// but before its calls were recorded leaves no record of a call the host may have sent
    /// already, and the host retries it after the restart. Only the newest reply can hold
    /// such a call: the model writes its next reply only once every earlier call has its
    /// result. So a newest reply without calls leaves nothing to fence.
    ///
    /// Whether the reply holds calls is read from its body through the host's entry codec,
    /// with the session's lock released while the host serves it. A body that can't be read
    /// or decoded is fenced all the same: a reply with no calls has no call key to stop.
    async fn restore_frontier(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        boundary: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<String>, Error> {
        let (newest, read) = self.store.snapshot(session_ref, |tx| {
            let mut newest: Vec<_> = tx
                .newest_reply_through(&session.lineage, boundary)?
                .into_iter()
                .collect();
            let read = tx.body_read(&mut newest)?;
            Ok((newest, read))
        })?;
        let Some(mid) = newest.first().map(|entry| entry.mid.clone()) else {
            return Ok(None);
        };
        let calls = match self
            .fill_bodies_unlocked(session_ref, guard, newest, read)
            .await?
        {
            Ok(entries) => super::store::entry_codec::for_session(session)
                .ok()
                .zip(
                    entries
                        .first()
                        .and_then(|entry| serde_json::from_str(&entry.raw).ok()),
                )
                .map(|(codec, body): (_, serde_json::Value)| {
                    codec.tool_call_at(&body, 0).is_some()
                }),
            Err(error) => {
                tracing::warn!(target: "runner", session_ref, %mid, %error,
                    "the newest stored reply of a restored session can't be read; its calls are fenced");
                None
            }
        };
        Ok((calls != Some(false)).then_some(mid))
    }
}
