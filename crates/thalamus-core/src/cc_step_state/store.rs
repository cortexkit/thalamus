use crate::mid::provider_context::{ProviderContext, ProviderContexts};
use cortexkit_store::StorageDescriptor;
use rusqlite::OptionalExtension;

use super::*;

impl StepLedger {
    /// Read immutable source rows without acquiring the per-lineage async mutex.
    /// A compaction.setup or compaction.ride handler may read while the sender
    /// retains that mutex through upstream headers; taking it again would deadlock.
    pub fn snapshot_sources(&self, scope: &Scope) -> Result<Vec<SourceMessage>, Error> {
        self.lineage_sources(&scope.lineage_id())
    }

    /// Internal callers must establish session ownership before resolving a lineage ID.
    pub fn lineage_sources(&self, lineage: &str) -> Result<Vec<SourceMessage>, Error> {
        Ok(self.store.with_read(|conn| {
            let mut query=conn.prepare("SELECT ordinal,mid,ingest,provenance FROM cc_step_source WHERE lineage_id=?1 ORDER BY ordinal")?;
            let rows=query.query_map([lineage],row_source)?;
            rows.collect()
        })?)
    }
    pub fn open(descriptor: &StorageDescriptor) -> Result<Self, Error> {
        Self::from_shared(Arc::new(cortexkit_store::open_sqlite(descriptor)?))
    }

    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, Error> {
        let outcome = store.migrate(NAMESPACE, MIGRATIONS)?;
        if outcome.store_ahead() {
            return Err(StoreError::Io(std::io::Error::other(
                "CC step schema is ahead of this binary",
            ))
            .into());
        }
        Ok(Self {
            store,
            high_water: None,
            actors: Mutex::new(HashMap::new()),
        })
    }

    /// Count history-line generations on the module's checked store reservations.
    pub fn with_high_water(mut self, handle: Arc<thalamus_high_water::HighWater>) -> Self {
        self.high_water = Some(handle);
        self
    }

    fn permit(&self, scope: &Scope) -> Arc<tokio::sync::Mutex<()>> {
        self.actors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(scope.lineage_id())
            .or_default()
            .clone()
    }

    /// Hold this actor through RPCs and provider response-header admission. The
    /// owned async permit can cross awaits without holding a SQLite connection.
    pub async fn actor<'a>(&'a self, scope: &'a Scope) -> Result<LineageActor<'a>, Error> {
        let actor = LineageActor {
            ledger: self,
            scope,
            _permit: Permit::Owned(self.permit(scope).lock_owned().await),
        };
        actor.touch()?;
        Ok(actor)
    }

    /// Blocking counterpart for synchronous callers outside a Tokio runtime.
    /// Each durable edit is fenced; the connection is released between edits.
    pub fn with_actor<T>(
        &self,
        scope: &Scope,
        action: impl FnOnce(&LineageActor<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let actor = LineageActor {
            ledger: self,
            scope,
            _permit: Permit::Owned(self.permit(scope).blocking_lock_owned()),
        };
        actor.touch()?;
        action(&actor)
    }

    /// Like [`Self::actor`], but owned, so it can travel with a request through
    /// provider dispatch.
    pub async fn hold(self: &Arc<Self>, scope: Scope) -> Result<HeldActor, Error> {
        let permit = self.permit(&scope).lock_owned().await;
        let held = HeldActor {
            ledger: Arc::clone(self),
            scope,
            permit,
        };
        held.actor().touch()?;
        Ok(held)
    }

    /// The lineage a conversation key serves now, creating its first one. A key whose
    /// recorded project differs is refused rather than silently moved.
    pub fn current_scope(&self, project: &str, conversation_key: &str) -> Result<Scope, Error> {
        let head = self.head_or_insert(project, conversation_key)?;
        Ok(Scope {
            project: head.project,
            conversation_key: conversation_key.to_string(),
            epoch: head.fork,
        })
    }

    /// The recorded head for a key, if any lineage has ever served it.
    pub fn head(&self, conversation_key: &str) -> Result<Option<Head>, Error> {
        Ok(self
            .store
            .with_conn_fenced(|conn| load_head(conn, conversation_key))?)
    }

    fn head_or_insert(&self, project: &str, conversation_key: &str) -> Result<Head, Error> {
        self.store
            .with_conn_fenced(|conn| {
                if let Some(head) = load_head(conn, conversation_key)? {
                    return Ok(if head.project == project {
                        Ok(head)
                    } else {
                        Err(Refusal::ScopeMismatch)
                    });
                }
                let head = Head {
                    project: project.to_string(),
                    fork: self.high_water.as_ref().map_or(0, |h| {
                        let floor = h.floor(thalamus_high_water::LINEAGES.name);
                        if floor == 0 {
                            0
                        } else {
                            floor.saturating_add(1)
                        }
                    }),
                };
                if let Some(high_water) = &self.high_water {
                    high_water
                        .admit(conn, thalamus_high_water::LINEAGES.name, 1)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                }
                save_head(conn, conversation_key, &head)?;
                Ok(Ok(head))
            })?
            .map_err(Error::Refused)
    }

    /// Move a key to a fresh lineage after its served history diverged from immutable
    /// ingest. Only the lineage the caller observed may be moved, so two racing turns
    /// cannot fork twice for one divergence. A classifier re-pin creates a head under
    /// its new key instead. Retained answers and provider ancestry commit with that
    /// head, before the child re-admits its immutable source messages.
    pub fn fork(
        &self,
        from: &Scope,
        conversation_key: &str,
        retained_provider_context: Option<ProviderContext>,
    ) -> Result<Scope, Error> {
        self.fork_inner(from, conversation_key, retained_provider_context, None)
    }

    /// Recover under a generation floor supplied by the store's high-water clock.
    /// The floor must exceed every generation allocated before the restore, not
    /// merely those present in SQLite. Ordinary fork commits must report their
    /// generation to that clock in the same transaction before this API is safe
    /// to call after rollback. The gateway installs that clock with `with_high_water`.
    pub fn fork_after_state_loss(
        &self,
        from: &Scope,
        session: &str,
        generation_floor: u64,
    ) -> Result<Scope, Error> {
        self.fork_inner(
            from,
            &from.conversation_key,
            Some(ProviderContext {
                session: session.into(),
                descends_from: None,
            }),
            Some(generation_floor),
        )
    }

    fn fork_inner(
        &self,
        from: &Scope,
        conversation_key: &str,
        retained_provider_context: Option<ProviderContext>,
        generation_floor: Option<u64>,
    ) -> Result<Scope, Error> {
        ProviderContexts::from_shared(Arc::clone(&self.store))?;
        self.store
            .with_conn_fenced(|conn| {
                let Some(head) = load_head(conn, &from.conversation_key)? else {
                    return Ok(Err(Refusal::ScopeMismatch));
                };
                if head.project != from.project || head.fork != from.epoch {
                    return Ok(Err(Refusal::ScopeMismatch));
                }
                let fork = if conversation_key == from.conversation_key {
                    let Some(fork) = head.fork.checked_add(1) else {
                        return Ok(Err(Refusal::ExhaustedOrdinal));
                    };
                    fork.max(generation_floor.unwrap_or(0)).max(
                        self.high_water
                            .as_ref()
                            .map_or(0, |h| h.floor(thalamus_high_water::LINEAGES.name)),
                    )
                } else if let Some(existing) = load_head(conn, conversation_key)? {
                    return Ok(if existing.project == from.project {
                        Ok(Scope {
                            project: existing.project,
                            conversation_key: conversation_key.to_owned(),
                            epoch: existing.fork,
                        })
                    } else {
                        Err(Refusal::ScopeMismatch)
                    });
                } else {
                    self.high_water
                        .as_ref()
                        .map_or(0, |h| h.floor(thalamus_high_water::LINEAGES.name))
                };
                let child = Scope {
                    project: head.project.clone(),
                    conversation_key: conversation_key.to_owned(),
                    epoch: fork,
                };
                if let Some(high_water) = &self.high_water {
                    high_water
                        .admit(
                            conn,
                            thalamus_high_water::LINEAGES.name,
                            fork.saturating_sub(head.fork),
                        )
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                }
                let context = retained_provider_context
                    .unwrap_or_else(|| ProviderContext::fresh(&child.lineage_id()));
                if let Some(descent) = &context.descends_from {
                    if descent.lineage_id != from.lineage_id() {
                        return Ok(Err(Refusal::ScopeMismatch));
                    }
                    inherit_retained(conn, from, &child, descent.through_ordinal)?;
                }
                ProviderContexts::get_or_insert_on(conn, &child.lineage_id(), &context)?;
                let head = Head {
                    project: head.project,
                    fork,
                };
                save_head(conn, conversation_key, &head)?;
                Ok(Ok(child))
            })?
            .map_err(Error::Refused)
    }

    /// Finish without acquiring the lineage permit because another request may
    /// already be preparing while this request's body finishes. Returns false if
    /// the row is no longer opened or was reconciled; in that case the served
    /// ordinal watermark is unchanged, even for a clean outcome.
    pub fn finish_completion(
        &self,
        scope: &Scope,
        request_id: &str,
        outcome: CompletionOutcome,
    ) -> Result<bool, Error> {
        self.finish_completion_with_measurement(scope, request_id, outcome, None)
    }

    /// Finish the response and commit its measured request-size ratio in the same
    /// transaction when the completed response contains a usable input measurement.
    pub fn finish_completion_with_measurement(
        &self,
        scope: &Scope,
        request_id: &str,
        outcome: CompletionOutcome,
        measurement: Option<crate::usage_store::RequestSizeMeasurement>,
    ) -> Result<bool, Error> {
        Ok(self.store.with_conn_fenced(|conn| {
            let completed = terminal_completion(
                &Tx {
                    conn,
                    lineage: scope.lineage_id(),
                },
                request_id,
                outcome,
            )?;
            if outcome == CompletionOutcome::Clean {
                if let Some(measurement) = measurement {
                    crate::usage_store::persist_measurement_on(
                        conn,
                        &scope.conversation_key,
                        measurement,
                    )?;
                }
            }
            Ok(completed)
        })?)
    }
}

impl LineageActor<'_> {
    pub fn lineage_id(&self) -> String {
        self.scope.lineage_id()
    }

    pub fn scope(&self) -> &Scope {
        self.scope
    }

    /// Run one durable step in a single fenced transaction. A refusal is decided before
    /// any write, so a refused candidate cannot advance a high-water mark or replace
    /// bytes; the transaction commits only what the step wrote.
    fn tx<T>(
        &self,
        action: impl FnOnce(&Tx<'_>, &mut LineageState) -> rusqlite::Result<Result<T, Refusal>>,
    ) -> Result<T, Error> {
        self.ledger
            .store
            .with_conn_fenced(|conn| {
                let tx = Tx {
                    conn,
                    lineage: self.scope.lineage_id(),
                };
                let mut state = load_state(&tx, self.scope)?;
                if state.scope != *self.scope {
                    return Ok(Err(Refusal::ScopeMismatch));
                }
                action(&tx, &mut state)
            })?
            .map_err(Error::Refused)
    }

    /// Create the lineage row if it is missing, and check that an existing one belongs
    /// to this scope. An existing row is not rewritten.
    pub(super) fn touch(&self) -> Result<(), Error> {
        self.tx(|tx, state| {
            let exists = tx
                .conn
                .query_row(
                    "SELECT 1 FROM cc_step_lineage WHERE lineage_id = ?1",
                    [&tx.lineage],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            if !exists {
                save_state(tx, state)?;
            }
            Ok(Ok(()))
        })
    }

    pub fn lane(&self) -> Result<LaneState, Error> {
        self.tx(|_, state| Ok(Ok(state.lane.clone())))
    }

    /// Edit the lane state in the lineage's own transaction. A refusal leaves it
    /// unchanged.
    pub fn update_lane<T>(
        &self,
        action: impl FnOnce(&mut LaneState) -> Result<T, Refusal>,
    ) -> Result<T, Error> {
        self.tx(|tx, state| {
            let before = state.lane.clone();
            let result = action(&mut state.lane);
            if result.is_ok() {
                let range_to = state.lane.applied.as_ref().map_or(0, |view| view.range_to);
                if range_to > 0 && state.lane.applied != before.applied {
                    report_served(tx, state, range_to - 1)?;
                }
            }
            if result.is_ok() && state.lane != before {
                save_state(tx, state)?;
            }
            Ok(result)
        })
    }

    /// Retire old provider-request recipes and remove shared byte chunks only after
    /// no remaining request references them.
    pub fn retire_publications_except(&self, keep: &str) -> Result<(), Error> {
        self.tx(|tx, _| {
            tx.conn.execute(
                "DELETE FROM cc_step_publication WHERE lineage_id = ?1 AND request_id != ?2",
                rusqlite::params![tx.lineage, keep],
            )?;
            tx.conn.execute(
                "DELETE FROM cc_step_asset WHERE NOT EXISTS
                (SELECT 1 FROM cc_step_asset_ref r WHERE r.digest = cc_step_asset.digest)",
                [],
            )?;
            Ok(Ok(()))
        })
    }

    pub fn next_ordinal(&self) -> Result<u64, Error> {
        self.tx(|_, state| Ok(Ok(state.next_ordinal)))
    }

    /// Reserve the sequence and insert the opened row before any hook freeze or
    /// provider send. Duplicate request ids are refused, not reopened.
    pub fn open_completion(
        &self,
        request_id: &str,
        boot_id: &str,
        carried_through: u64,
    ) -> Result<Completion, Error> {
        self.open_completion_inner(request_id, boot_id, carried_through, true)
    }
    pub fn open_side_completion(
        &self,
        request_id: &str,
        boot_id: &str,
        carried_through: u64,
    ) -> Result<Completion, Error> {
        self.open_completion_inner(request_id, boot_id, carried_through, false)
    }
    fn open_completion_inner(
        &self,
        request_id: &str,
        boot_id: &str,
        carried_through: u64,
        updates_served: bool,
    ) -> Result<Completion, Error> {
        self.tx(|tx, _| {
            if completion_by_request(tx, request_id)?.is_some() {
                return Ok(Err(Refusal::CompletionExists));
            }
            let service = load_service(tx)?;
            // SQLite stores signed integers; leave room for the durable successor.
            if service.next_dispatch_seq >= i64::MAX as u64 {
                return Ok(Err(Refusal::ExhaustedDispatchSequence));
            }
            tx.conn.execute(
                "INSERT INTO cc_step_service (lineage_id, next_dispatch_seq) VALUES (?1, ?2)
                 ON CONFLICT(lineage_id) DO UPDATE SET next_dispatch_seq = excluded.next_dispatch_seq",
                rusqlite::params![tx.lineage, service.next_dispatch_seq + 1],
            )?;
            tx.conn.execute(
                "INSERT INTO cc_step_completion
                 (lineage_id, request_id, dispatch_seq, boot_id, carried_through, state, failed_before_headers, reconciled,updates_served)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'opened', 0, 0,?6)",
                rusqlite::params![tx.lineage, request_id, service.next_dispatch_seq, boot_id, carried_through,updates_served],
            )?;
            Ok(Ok(Completion {
                request_id: request_id.to_string(),
                dispatch_seq: service.next_dispatch_seq,
                boot_id: boot_id.to_string(),
                carried_through,
                state: CompletionState::Opened,
                failed_before_headers: false,
                reconciled: false,
            }))
        })
    }

    pub fn service(&self) -> Result<ServiceState, Error> {
        self.tx(|tx, _| Ok(Ok(load_service(tx)?)))
    }

    /// Carry a durable clean-response bound only when the same source prefix has
    /// been copied into this new lineage. Completion rows remain with their own
    /// requests; the new lineage's dispatch sequence still starts independently.
    pub fn restore_served_bound(&self, through: u64) -> Result<(), Error> {
        self.tx(|tx,state| {
            if through>=state.next_ordinal {return Ok(Err(Refusal::UnknownSource));}
            let current=load_service(tx)?;
            let bound=current.served_through_ordinal.map_or(through,|old|old.max(through));
            tx.conn.execute("INSERT INTO cc_step_service(lineage_id,served_through_ordinal,next_dispatch_seq) VALUES (?1,?2,?3) ON CONFLICT(lineage_id) DO UPDATE SET served_through_ordinal=excluded.served_through_ordinal",rusqlite::params![tx.lineage,bound,current.next_dispatch_seq])?;
            Ok(Ok(()))
        })
    }

    pub fn completions(&self) -> Result<Vec<Completion>, Error> {
        self.tx(|tx, _| Ok(Ok(load_completions(tx)?)))
    }

    /// Reconcile abandoned sends before admitting new source messages. The caller
    /// keeps each response writer in the live set until its terminal transaction
    /// returns, including a failed write. Boot identity prevents an old process's
    /// unfinished row from appearing live.
    /// Do not report these requests' hook edits as unserved: saved message bytes,
    /// including their admission tags, still replay on a later send. Such reports
    /// belong only to edits that can never reach the provider because the message
    /// was frozen without them or removed from history by compaction.
    pub fn reconcile_completions(
        &self,
        boot_id: &str,
        live_request_ids: &HashSet<String>,
    ) -> Result<Vec<Completion>, Error> {
        self.tx(|tx, state| {
            let mut reconciled = Vec::new();
            for mut completion in load_completions(tx)? {
                if completion.boot_id == boot_id
                    && live_request_ids.contains(&completion.request_id)
                {
                    continue;
                }
                if reconcile_completion(tx, &completion.request_id)? {
                    completion.state = CompletionState::Unclean;
                    completion.reconciled = true;
                    reconciled.push(completion);
                }
            }
            if let Some(last_ordinal) = state.next_ordinal.checked_sub(1) {
                tx.conn.execute(
                    "DELETE FROM cc_step_completion WHERE lineage_id = ?1
                     AND (state = 'clean' OR reconciled = 1) AND carried_through < ?2",
                    rusqlite::params![tx.lineage, last_ordinal],
                )?;
            }
            Ok(Ok(reconciled))
        })
    }

    pub fn sources(&self) -> Result<Vec<SourceMessage>, Error> {
        self.tx(|tx, _| Ok(Ok(load_sources(tx)?)))
    }

    /// Before a forked child admits its first request, compare equivalent wrappers
    /// against the parent's original ingest, never the inherited served bytes.
    /// A restart can otherwise assign a new MID to a scalar/block form flip.
    pub fn retained_sources(&self) -> Result<Vec<SourceMessage>, Error> {
        self.tx(|tx, _| {
            let context = ProviderContexts::load_on(tx.conn, &tx.lineage)?;
            let Some(descent) = context.and_then(|context| context.descends_from) else {
                return Ok(Ok(Vec::new()));
            };
            let mut statement = tx.conn.prepare(
                "SELECT ordinal, mid, ingest, provenance FROM cc_step_source
                 WHERE lineage_id = ?1 AND ordinal <= ?2 ORDER BY ordinal",
            )?;
            let sources = statement
                .query_map(
                    rusqlite::params![descent.lineage_id, descent.through_ordinal],
                    row_source,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Ok(sources))
        })
    }

    pub fn admit(&self, source: SourceMessage) -> Result<Admission, Error> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64;
        self.admit_at(source, now)
    }

    /// A turn can use one wall-clock time for its whole admitted batch. Replays
    /// preserve the first time, even when the caller presents a later timestamp.
    pub fn admit_at(&self, source: SourceMessage, admitted_at_ms: i64) -> Result<Admission, Error> {
        self.admit_atomic(source, admitted_at_ms, |_, _, _| Ok(()))
    }

    /// Commit runner-owned side tables with source admission. Readers cannot see
    /// a source before its tag metadata exists, even when they race a bus wake.
    /// The callback must use this connection, never open a nested store transaction.
    pub fn admit_atomic(
        &self,
        source: SourceMessage,
        admitted_at_ms: i64,
        metadata: impl FnOnce(&rusqlite::Connection, &SourceMessage, bool) -> rusqlite::Result<()>,
    ) -> Result<Admission, Error> {
        self.tx(|tx, state| {
            if let Some(known) = source_by_mid(tx, &source.mid)? {
                if known.ordinal != source.ordinal || known.ingest != source.ingest {
                    return Ok(Err(Refusal::IdentityMismatch));
                }
                metadata(tx.conn, &known, false)?;
                return Ok(Ok(Admission {
                    source: known,
                    newly_admitted: false,
                }));
            }
            if source.ordinal != state.next_ordinal {
                return Ok(Err(Refusal::OrdinalReuse));
            }
            let Some(next) = source.ordinal.checked_add(1) else {
                return Ok(Err(Refusal::ExhaustedOrdinal));
            };
            insert_source_at(tx, &source, Some(admitted_at_ms))?;
            metadata(tx.conn, &source, true)?;
            inherit_reused(tx, state, &source)?;
            state.next_ordinal = next;
            state.updated_at_ms = Some(admitted_at_ms);
            save_state(tx, state)?;
            Ok(Ok(Admission {
                source,
                newly_admitted: true,
            }))
        })
    }

    pub fn source_admitted_at_ms(&self, mid: &str) -> Result<Option<i64>, Error> {
        self.tx(|tx, _| {
            tx.conn
                .query_row(
                    "SELECT admitted_at_ms FROM cc_step_source WHERE lineage_id=?1 AND mid=?2",
                    rusqlite::params![tx.lineage, mid],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .optional()
                .map(|value| Ok(value.flatten()))
        })
    }

    pub fn updated_at_ms(&self) -> Result<Option<i64>, Error> {
        self.tx(|_, state| Ok(Ok(state.updated_at_ms)))
    }

    /// Import only untagged originals with exact legacy identity evidence. Require
    /// every active pin; displaced pins may be omitted when their originals are lost.
    /// Omitted retired ordinals stay reserved by the imported high-water mark.
    pub fn import_mid(&self, originals: &[ImportMessage]) -> Result<(), Error> {
        self.tx(|tx, state| {
            let (pins, history, next) =
                crate::mid::store::import_snapshot_in_conn(tx.conn, &self.scope.conversation_key)?;
            if pins.is_empty() && history.is_empty() {
                return Ok(Err(Refusal::InvalidImport));
            }
            if pins.iter().any(|pin| {
                !originals.iter().any(|original| {
                    original.source.mid == crate::mid::mid_for_ordinal(pin.ordinal)
                        && original.source.ordinal == pin.ordinal
                })
            }) {
                return Ok(Err(Refusal::InvalidImport));
            }
            // Re-imports are idempotent. An import whose high-water mark is below the
            // lineage's `next_ordinal` (messages were admitted since) is refused, so an
            // import can never lower `next_ordinal` or overwrite a source.
            if state.next_ordinal > next {
                return Ok(Err(Refusal::InvalidImport));
            }
            // Validate every original before writing any, so a refusal writes nothing.
            let mut fresh = Vec::new();
            for original in originals {
                let source = &original.source;
                let valid_active = pins.iter().any(|pin| {
                    crate::mid::mid_for_ordinal(pin.ordinal) == source.mid
                        && pin.ordinal == source.ordinal
                        && pin.identity_fp.as_deref() == Some(original.legacy_identity_fp.as_str())
                });
                let valid_history = history.iter().any(|pin| {
                    crate::mid::mid_for_ordinal(pin.ordinal) == source.mid
                        && pin.ordinal == source.ordinal
                        && pin.identity_fp == original.legacy_identity_fp
                });
                if !valid_active && !valid_history {
                    return Ok(Err(Refusal::InvalidImport));
                }
                if let Some(known) = source_by_mid(tx, &source.mid)? {
                    if known.ordinal != source.ordinal || known.ingest != source.ingest {
                        return Ok(Err(Refusal::IdentityMismatch));
                    }
                } else {
                    if ordinal_taken(tx, source.ordinal)?
                        || fresh
                            .iter()
                            .any(|other: &&SourceMessage| other.ordinal == source.ordinal)
                    {
                        return Ok(Err(Refusal::OrdinalReuse));
                    }
                    fresh.push(source);
                }
            }
            for source in fresh {
                insert_source(tx, source)?;
            }
            state.next_ordinal = next;
            save_state(tx, state)?;
            Ok(Ok(()))
        })
    }

    /// Persist the original correlation fence before invoking Magic Context's hook.
    /// Recovery resumes this request instead of allocating a second set of tags.
    pub fn begin_step(&self, fence: StepFence) -> Result<StepRecord, Error> {
        self.tx(|tx, _| {
            if source_by_mid(tx, &fence.source_mid)?.is_none() {
                return Ok(Err(Refusal::UnknownSource));
            }
            if let Some(known) = record_by_mid(tx, &fence.source_mid)? {
                if known.fence != fence {
                    return Ok(Err(Refusal::FenceMismatch));
                }
                return Ok(Ok(known));
            }
            let reused: Option<String> = tx
                .conn
                .query_row(
                    "SELECT source_mid FROM cc_step_record WHERE lineage_id = ?1 AND request_id = ?2",
                    rusqlite::params![tx.lineage, fence.request_id],
                    |row| row.get(0),
                )
                .optional()?;
            if reused.is_some() {
                return Ok(Err(Refusal::FenceMismatch));
            }
            if fence.parts.is_empty()
                || fence
                    .parts
                    .iter()
                    .enumerate()
                    .any(|(index, part)| part.is_empty() || fence.parts[..index].contains(part))
            {
                return Ok(Err(Refusal::PartialOutcome));
            }
            let record = StepRecord {
                format: 1,
                fence,
                answer: None,
                served: None,
                reported: false,
            };
            save_record(tx, &record, true)?;
            Ok(Ok(record))
        })
    }

    pub fn steps(&self) -> Result<Vec<StepRecord>, Error> {
        self.tx(|tx, _| {
            let mut statement = tx.conn.prepare(
                "SELECT record_json FROM cc_step_record WHERE lineage_id = ?1 ORDER BY source_mid",
            )?;
            let rows = statement.query_map([&tx.lineage], |row| row.get::<_, String>(0))?;
            let mut records = Vec::new();
            for row in rows {
                records.push(serde_json::from_str(&row?).map_err(json_error)?);
            }
            Ok(Ok(records))
        })
    }
    pub fn step_record(&self, mid: &str) -> Result<Option<StepRecord>, Error> {
        self.tx(|tx, _| Ok(Ok(record_by_mid(tx, mid)?)))
    }

    /// Freeze an answer in format 2 together with its validated upstream message
    /// bytes, excluding transport metadata. Non-empty Applied operations require
    /// those bytes; empty operations and Unavailable answers may omit them.
    /// The store computes the digest, so callers cannot supply another source's
    /// digest. Answered records are never rewritten, including legacy records
    /// encountered during recovery.
    pub fn freeze_step_with_served(
        &self,
        fence: &StepFence,
        answer: FrozenAnswer,
        served: Option<Vec<u8>>,
    ) -> Result<FrozenAnswer, Error> {
        self.freeze_step_with_report(fence, answer, served, &[])
    }

    /// Remove subjects reported on successfully validated hook replies only when
    /// their message answer is durably frozen. If this answer is unavailable, its
    /// own subjects are added after the removal so they still need a later report.
    pub fn freeze_step_with_report(
        &self,
        fence: &StepFence,
        answer: FrozenAnswer,
        served: Option<Vec<u8>>,
        acknowledged: &[UnservedSubject],
    ) -> Result<FrozenAnswer, Error> {
        self.freeze_step_inner(fence, answer, served, acknowledged)
    }

    fn freeze_step_inner(
        &self,
        fence: &StepFence,
        answer: FrozenAnswer,
        served: Option<Vec<u8>>,
        acknowledged: &[UnservedSubject],
    ) -> Result<FrozenAnswer, Error> {
        let format = 2;
        self.tx(|tx, state| {
            let Some(mut record) = record_by_mid(tx, &fence.source_mid)? else {
                return Ok(Err(Refusal::UnknownSource));
            };
            if record.fence != *fence {
                return Ok(Err(Refusal::FenceMismatch));
            }
            if let Some(frozen) = &record.answer {
                return Ok(Ok(frozen.clone()));
            }
            if let MessageOutcome::Applied(subjects) = &answer.outcome {
                if subjects
                    .iter()
                    .map(|subject| &subject.part)
                    .collect::<Vec<_>>()
                    != fence.parts.iter().collect::<Vec<_>>()
                {
                    return Ok(Err(Refusal::PartialOutcome));
                }
                // Malformed operation bytes cannot establish that there are no edits.
                // Require served bytes rather than committing an ambiguous answer.
                let has_ops = subjects.iter().any(|subject| {
                    serde_json::from_slice::<Vec<serde_json::Value>>(&subject.operations)
                        .map_or(true, |ops| !ops.is_empty())
                });
                if format == 2 && has_ops && served.is_none() {
                    return Ok(Err(Refusal::MissingServedMessage));
                }
            }
            let served = match served.map(String::from_utf8).transpose() {
                Ok(bytes) => bytes,
                Err(_) => return Ok(Err(Refusal::InvalidServedUtf8)),
            };
            record.format = format;
            record.served = served.map(|bytes| ServedMessage::new(&fence.source_mid, bytes));
            record.answer = Some(answer.clone());
            let before = state.lane.clone();
            state.lane.acknowledge_unserved(acknowledged);
            if format == 2 && matches!(answer.outcome, MessageOutcome::Unavailable { .. }) {
                report_record(tx, &mut state.lane, &mut record)?;
            }
            save_record(tx, &record, false)?;
            if state.lane != before {
                save_state(tx, state)?;
            }
            Ok(Ok(answer))
        })
    }

    pub fn prepare_publication(&self, intent: PublicationIntent) -> Result<Publication, Error> {
        self.tx(|tx, _| {
            let known = match publication_by_request(tx, &intent.request_id)? {
                Ok(known) => known,
                Err(reason) => return Ok(Err(reason)),
            };
            if let Some(known) = known {
                if known.intent != intent {
                    return Ok(Err(Refusal::PublicationMismatch));
                }
                return Ok(Ok(known));
            }
            let mut answer_digests = Vec::new();
            // Prove that every published message exists and has a frozen answer in
            // this transaction. Only IDs and hook records are needed, not the original
            // message/provenance blobs or two newly prepared queries per message.
            let mut statement = tx.conn.prepare_cached(
                "SELECT s.mid, r.record_json FROM cc_step_source s
                 LEFT JOIN cc_step_record r ON s.lineage_id = r.lineage_id AND s.mid = r.source_mid
                 WHERE s.lineage_id = ?1",
            )?;
            let records = statement
                .query_map([&tx.lineage], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
                })?
                .collect::<rusqlite::Result<HashMap<_, _>>>()?;
            for mid in &intent.source_mids {
                let Some(record) = records.get(mid) else {
                    return Ok(Err(Refusal::UnknownSource));
                };
                let record: Option<StepRecord> = record
                    .as_ref()
                    .map(|json| serde_json::from_str(json).map_err(json_error))
                    .transpose()?;
                let Some(answer) = record.and_then(|record| record.answer) else {
                    return Ok(Err(Refusal::UnfrozenSource));
                };
                answer_digests.push(digest_fields(&[&answer.wire]));
            }
            let publication = Publication {
                envelope_digest: digest_fields(&[&intent.envelope]),
                answer_digests,
                intent,
                dispatch: DispatchState::Prepared,
            };
            save_publication(tx, &publication, true)?;
            // Reconstruct the stored provider request before authorizing dispatch.
            // Damaged shared chunks must refuse, not change the bytes after a crash.
            match publication_by_request(tx, &publication.intent.request_id)? {
                Ok(Some(rebuilt)) => Ok(Ok(rebuilt)),
                _ => Ok(Err(Refusal::PublicationMismatch)),
            }
        })
    }

    pub fn publication(&self, request_id: &str) -> Result<Option<Publication>, Error> {
        self.tx(|tx, _| publication_by_request(tx, request_id))
    }

    /// Call only after dispatch reached the provider, not when an intent was made.
    pub fn record_dispatched(&self, request_id: &str, envelope_digest: &str) -> Result<(), Error> {
        self.tx(|tx, _| {
            let Some(mut publication) = publication_metadata(tx, request_id)? else {
                return Ok(Err(Refusal::PublicationMismatch));
            };
            if publication.envelope_digest != envelope_digest {
                return Ok(Err(Refusal::PublicationMismatch));
            }
            if publication.dispatch == DispatchState::Prepared {
                publication.dispatch = DispatchState::Dispatched;
                save_publication(tx, &publication, false)?;
            }
            Ok(Ok(()))
        })
    }

    pub fn record_terminal(&self, request_id: &str, terminal: Vec<u8>) -> Result<(), Error> {
        self.tx(|tx, _| {
            let Some(mut publication) = publication_metadata(tx, request_id)? else {
                return Ok(Err(Refusal::PublicationMismatch));
            };
            match &publication.dispatch {
                DispatchState::Prepared => return Ok(Err(Refusal::NotDispatched)),
                DispatchState::Terminal(known) if *known != terminal => {
                    return Ok(Err(Refusal::PublicationMismatch))
                }
                _ => {}
            }
            publication.dispatch = DispatchState::Terminal(terminal);
            save_publication(tx, &publication, false)?;
            Ok(Ok(()))
        })
    }
}

/// One fenced transaction scoped to one lineage.
pub(super) struct Tx<'c> {
    pub(super) conn: &'c rusqlite::Transaction<'c>,
    pub(super) lineage: String,
}

/// A fork may reuse a message ID after an earlier message was edited. Save the
/// parent's completed answer with that message's original bytes in one transaction:
/// a crash must not leave the message saved without its answer, since asking the
/// provider again could assign a different tag to the same ID. Skip unfinished calls.
fn inherit_reused(
    tx: &Tx<'_>,
    state: &mut LineageState,
    source: &SourceMessage,
) -> rusqlite::Result<()> {
    if record_by_mid(tx, &source.mid)?.is_some() {
        return Ok(());
    }
    // Standalone ledgers need not have provider sessions. Fork creation installs
    // this table before saving the parent link that authorizes inheritance.
    let has_contexts: bool = tx.conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cc_step_provider_context')",
        [],
        |row| row.get(0),
    )?;
    if !has_contexts {
        return Ok(());
    }
    let context = ProviderContexts::load_on(tx.conn, &tx.lineage)?;
    let Some(descent) = context.and_then(|context| context.descends_from) else {
        return Ok(());
    };
    let inherited: Option<(String, String)> = tx
        .conn
        .query_row(
            "SELECT r.record_json, l.state_json FROM cc_step_source s
         JOIN cc_step_record r ON r.lineage_id = s.lineage_id AND r.source_mid = s.mid
         JOIN cc_step_lineage l ON l.lineage_id = s.lineage_id
         WHERE s.lineage_id = ?1 AND s.mid = ?2 AND s.ordinal = ?3 AND s.ingest = ?4",
            rusqlite::params![
                descent.lineage_id,
                source.mid,
                source.ordinal,
                source.ingest
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((encoded, parent_state)) = inherited else {
        return Ok(());
    };
    let record: StepRecord = serde_json::from_str(&encoded).map_err(json_error)?;
    if record.answer.is_none() {
        return Ok(());
    }
    // Copy the saved record verbatim. Reapplying operations could change the exact
    // tagged JSON spelling or wrapper; resetting the report mark could report the
    // same burned subjects twice. Retained-prefix inheritance preserves these too.
    tx.conn.execute(
        "INSERT INTO cc_step_record (lineage_id, source_mid, request_id, record_json)
         VALUES (?1, ?2, ?3, ?4)",
        rusqlite::params![
            tx.lineage,
            record.fence.source_mid,
            record.fence.request_id,
            encoded
        ],
    )?;
    let parent: LineageState = serde_json::from_str(&parent_state).map_err(json_error)?;
    state.lane.unserved_subjects.extend(
        parent
            .lane
            .unserved_subjects
            .into_iter()
            .filter(|subject| subject.subject_mid == source.mid),
    );
    Ok(())
}

fn inherit_retained(
    conn: &rusqlite::Transaction<'_>,
    from: &Scope,
    child: &Scope,
    through_ordinal: u64,
) -> rusqlite::Result<()> {
    let parent_tx = Tx {
        conn,
        lineage: from.lineage_id(),
    };
    let child_tx = Tx {
        conn,
        lineage: child.lineage_id(),
    };
    let parent = load_state(&parent_tx, from)?;
    let mut state = LineageState::new(child.clone());
    let mut retained_mids = HashSet::new();
    let mut statement = conn.prepare(
        "SELECT s.mid, r.record_json FROM cc_step_source s LEFT JOIN cc_step_record r
         ON s.lineage_id = r.lineage_id AND s.mid = r.source_mid
         WHERE s.lineage_id = ?1 AND ?2 >= s.ordinal ORDER BY s.ordinal",
    )?;
    let rows = statement.query_map(
        rusqlite::params![parent_tx.lineage, through_ordinal],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
    )?;
    for row in rows {
        let (mid, encoded) = row?;
        retained_mids.insert(mid);
        if let Some(encoded) = encoded {
            let record: StepRecord = serde_json::from_str(&encoded).map_err(json_error)?;
            if record.answer.is_some() {
                // Copy the stored payload, not a reconstructed answer: format, bytes,
                // digest and the report mark must survive even before child admission.
                conn.execute(
                    "INSERT INTO cc_step_record (lineage_id, source_mid, request_id, record_json)
                     VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![
                        child_tx.lineage,
                        record.fence.source_mid,
                        record.fence.request_id,
                        encoded
                    ],
                )?;
            }
        }
    }
    state.lane.unserved_subjects = parent
        .lane
        .unserved_subjects
        .into_iter()
        .filter(|subject| retained_mids.contains(&subject.subject_mid))
        .collect();
    save_state(&child_tx, &state)?;
    let watermark = load_service(&parent_tx)?
        .served_through_ordinal
        .map(|ordinal| ordinal.min(through_ordinal));
    // Completion evidence belongs to requests made by this lineage, not its parent.
    conn.execute(
        "INSERT INTO cc_step_service (lineage_id, served_through_ordinal, next_dispatch_seq)
         VALUES (?1, ?2, 1)",
        rusqlite::params![child_tx.lineage, watermark],
    )?;
    Ok(())
}

/// Queue unserved hook subjects for messages that a compaction replacement removes
/// from history: their saved admission-tagged bytes will never be sent again.
/// A head message identical to the frozen served bytes still carries those tags.
/// Exclude messages confirmed by a clean provider response.
/// The per-message report marks and the queued identities commit together.
fn report_served(tx: &Tx<'_>, state: &mut LineageState, through: u64) -> rusqlite::Result<()> {
    let head: Vec<Box<serde_json::value::RawValue>> = state
        .lane
        .applied
        .as_ref()
        .map(|view| serde_json::from_str(&view.bytes))
        .transpose()
        .map_err(json_error)?
        .unwrap_or_default();
    let head_bytes: HashSet<_> = head.iter().map(|message| message.get()).collect();
    let watermark = load_service(tx)?.served_through_ordinal;
    let mut statement = tx.conn.prepare(
        "SELECT r.record_json FROM cc_step_record r JOIN cc_step_source s
         ON r.lineage_id = s.lineage_id AND r.source_mid = s.mid
         WHERE r.lineage_id = ?1 AND s.ordinal <= ?2 AND (?3 IS NULL OR s.ordinal > ?3)
         ORDER BY s.ordinal",
    )?;
    let records = statement
        .query_map(rusqlite::params![tx.lineage, through, watermark], |row| {
            row.get::<_, String>(0)
        })?;
    for record in records {
        let mut step: StepRecord = serde_json::from_str(&record?).map_err(json_error)?;
        let reemitted = step
            .served
            .as_ref()
            .is_some_and(|served| head_bytes.contains(served.bytes.as_str()));
        if step.served.is_some() && !step.reported && !reemitted {
            report_record(tx, &mut state.lane, &mut step)?;
            save_record(tx, &step, false)?;
        }
    }
    Ok(())
}

fn report_record(
    tx: &Tx<'_>,
    lane: &mut LaneState,
    record: &mut StepRecord,
) -> rusqlite::Result<()> {
    if record.reported {
        return Ok(());
    }
    let source =
        source_by_mid(tx, &record.fence.source_mid)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let message: serde_json::Value = serde_json::from_slice(&source.ingest).map_err(json_error)?;
    let hook = if message["role"] == "assistant" {
        UnservedHook::PostAssistant
    } else if message["content"]
        .as_array()
        .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_result"))
    {
        UnservedHook::PostTool
    } else {
        UnservedHook::PreUser
    };
    let mut subjects = HashSet::new();
    for part in &record.fence.parts {
        let subject = UnservedSubject {
            subject_mid: record.fence.source_mid.clone(),
            hook,
            subject_part: (hook == UnservedHook::PostTool).then(|| part.clone()),
        };
        if subjects.insert(subject.clone()) {
            lane.unserved_subjects.push(subject);
        }
    }
    record.reported = true;
    Ok(())
}

fn load_service(tx: &Tx<'_>) -> rusqlite::Result<ServiceState> {
    Ok(tx.conn.query_row(
        "SELECT served_through_ordinal, next_dispatch_seq FROM cc_step_service WHERE lineage_id = ?1",
        [&tx.lineage],
        |row| Ok(ServiceState { served_through_ordinal: row.get(0)?, next_dispatch_seq: row.get(1)? }),
    ).optional()?.unwrap_or_default())
}

fn row_completion(row: &rusqlite::Row<'_>) -> rusqlite::Result<Completion> {
    let state: String = row.get(4)?;
    Ok(Completion {
        request_id: row.get(0)?,
        dispatch_seq: row.get(1)?,
        boot_id: row.get(2)?,
        carried_through: row.get(3)?,
        state: match state.as_str() {
            "opened" => CompletionState::Opened,
            "clean" => CompletionState::Clean,
            "unclean" => CompletionState::Unclean,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        failed_before_headers: row.get(5)?,
        reconciled: row.get(6)?,
    })
}

fn completion_by_request(tx: &Tx<'_>, request_id: &str) -> rusqlite::Result<Option<Completion>> {
    tx.conn.query_row(
        "SELECT request_id, dispatch_seq, boot_id, carried_through, state, failed_before_headers, reconciled
         FROM cc_step_completion WHERE lineage_id = ?1 AND request_id = ?2",
        rusqlite::params![tx.lineage, request_id], row_completion,
    ).optional()
}

fn load_completions(tx: &Tx<'_>) -> rusqlite::Result<Vec<Completion>> {
    tx.conn.prepare(
        "SELECT request_id, dispatch_seq, boot_id, carried_through, state, failed_before_headers, reconciled
         FROM cc_step_completion WHERE lineage_id = ?1 ORDER BY dispatch_seq",
    )?.query_map([&tx.lineage], row_completion)?.collect()
}

pub(super) fn terminal_completion(
    tx: &Tx<'_>,
    request_id: &str,
    outcome: CompletionOutcome,
) -> rusqlite::Result<bool> {
    let (state, failed_before_headers) = match outcome {
        CompletionOutcome::Clean => ("clean", false),
        CompletionOutcome::Unclean {
            failed_before_headers,
        } => ("unclean", failed_before_headers),
    };
    let carried: Option<(u64, bool)> = tx
        .conn
        .query_row(
            "UPDATE cc_step_completion SET state = ?3, failed_before_headers = ?4
         WHERE lineage_id = ?1 AND request_id = ?2 AND state = 'opened' AND reconciled = 0
         RETURNING carried_through,updates_served",
            rusqlite::params![tx.lineage, request_id, state, failed_before_headers],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((carried_through, updates_served)) = carried else {
        return Ok(false);
    };
    if outcome == CompletionOutcome::Clean && updates_served {
        let changed = tx.conn.execute(
            "UPDATE cc_step_service SET served_through_ordinal =
             max(coalesce(served_through_ordinal, ?2), ?2) WHERE lineage_id = ?1",
            rusqlite::params![tx.lineage, carried_through],
        )?;
        if changed != 1 {
            return Err(rusqlite::Error::QueryReturnedNoRows);
        }
    }
    Ok(true)
}

fn reconcile_completion(tx: &Tx<'_>, request_id: &str) -> rusqlite::Result<bool> {
    Ok(tx.conn.execute(
        "UPDATE cc_step_completion SET state = 'unclean', reconciled = 1
         WHERE lineage_id = ?1 AND request_id = ?2 AND reconciled = 0 AND state IN ('opened', 'unclean')",
        rusqlite::params![tx.lineage, request_id],
    )? == 1)
}

fn load_state(tx: &Tx<'_>, scope: &Scope) -> rusqlite::Result<LineageState> {
    let encoded: Option<(String, Option<i64>)> = tx
        .conn
        .query_row(
            "SELECT state_json, updated_at_ms FROM cc_step_lineage WHERE lineage_id = ?1",
            [&tx.lineage],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((encoded, updated_at_ms)) = encoded else {
        return Ok(LineageState::new(scope.clone()));
    };
    let mut state: LineageState = serde_json::from_str(&encoded).map_err(json_error)?;
    state.updated_at_ms = updated_at_ms;
    // A row written before the per-message tables existed still carries its sources,
    // records and publications inline. Move them out once, in this same transaction.
    if !state.legacy_sources.is_empty()
        || !state.legacy_steps.is_empty()
        || !state.legacy_publications.is_empty()
    {
        for source in std::mem::take(&mut state.legacy_sources).into_values() {
            insert_source(tx, &source)?;
        }
        for record in std::mem::take(&mut state.legacy_steps).into_values() {
            save_record(tx, &record, true)?;
        }
        for publication in std::mem::take(&mut state.legacy_publications).into_values() {
            save_publication(tx, &publication, true)?;
        }
        save_state(tx, &state)?;
    }
    Ok(state)
}

fn save_state(tx: &Tx<'_>, state: &LineageState) -> rusqlite::Result<()> {
    let encoded = serde_json::to_string(state).map_err(json_error)?;
    tx.conn.execute(
        "INSERT INTO cc_step_lineage (lineage_id, state_json, updated_at_ms) VALUES (?1, ?2, ?3)
         ON CONFLICT(lineage_id) DO UPDATE SET state_json = excluded.state_json, updated_at_ms = excluded.updated_at_ms",
        rusqlite::params![tx.lineage, encoded, state.updated_at_ms],
    )?;
    Ok(())
}

fn row_source(row: &rusqlite::Row<'_>) -> rusqlite::Result<SourceMessage> {
    Ok(SourceMessage {
        ordinal: row.get::<_, i64>(0)? as u64,
        mid: row.get(1)?,
        ingest: row.get(2)?,
        provenance: row.get(3)?,
    })
}

fn load_sources(tx: &Tx<'_>) -> rusqlite::Result<Vec<SourceMessage>> {
    let mut statement = tx.conn.prepare(
        "SELECT ordinal, mid, ingest, provenance FROM cc_step_source
         WHERE lineage_id = ?1 ORDER BY ordinal",
    )?;
    let rows = statement.query_map([&tx.lineage], row_source)?;
    rows.collect()
}

fn source_by_mid(tx: &Tx<'_>, mid: &str) -> rusqlite::Result<Option<SourceMessage>> {
    tx.conn
        .query_row(
            "SELECT ordinal, mid, ingest, provenance FROM cc_step_source
             WHERE lineage_id = ?1 AND mid = ?2",
            rusqlite::params![tx.lineage, mid],
            row_source,
        )
        .optional()
}

fn ordinal_taken(tx: &Tx<'_>, ordinal: u64) -> rusqlite::Result<bool> {
    Ok(tx
        .conn
        .query_row(
            "SELECT 1 FROM cc_step_source WHERE lineage_id = ?1 AND ordinal = ?2",
            rusqlite::params![tx.lineage, ordinal as i64],
            |_| Ok(()),
        )
        .optional()?
        .is_some())
}

fn insert_source(tx: &Tx<'_>, source: &SourceMessage) -> rusqlite::Result<()> {
    insert_source_at(tx, source, None)
}

fn insert_source_at(
    tx: &Tx<'_>,
    source: &SourceMessage,
    admitted_at_ms: Option<i64>,
) -> rusqlite::Result<()> {
    tx.conn.execute(
        "INSERT INTO cc_step_source (lineage_id, ordinal, mid, ingest, provenance, admitted_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        rusqlite::params![
            tx.lineage,
            source.ordinal as i64,
            source.mid,
            source.ingest,
            source.provenance,
            admitted_at_ms
        ],
    )?;
    Ok(())
}

fn record_by_mid(tx: &Tx<'_>, mid: &str) -> rusqlite::Result<Option<StepRecord>> {
    let encoded: Option<String> = tx
        .conn
        .query_row(
            "SELECT record_json FROM cc_step_record WHERE lineage_id = ?1 AND source_mid = ?2",
            rusqlite::params![tx.lineage, mid],
            |row| row.get(0),
        )
        .optional()?;
    encoded
        .map(|encoded| serde_json::from_str(&encoded).map_err(json_error))
        .transpose()
}

fn save_record(tx: &Tx<'_>, record: &StepRecord, insert: bool) -> rusqlite::Result<()> {
    let encoded = serde_json::to_string(record).map_err(json_error)?;
    if insert {
        tx.conn.execute(
            "INSERT INTO cc_step_record (lineage_id, source_mid, request_id, record_json)
             VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![
                tx.lineage,
                record.fence.source_mid,
                record.fence.request_id,
                encoded
            ],
        )?;
    } else {
        tx.conn.execute(
            "UPDATE cc_step_record SET record_json = ?3 WHERE lineage_id = ?1 AND source_mid = ?2",
            rusqlite::params![tx.lineage, record.fence.source_mid, encoded],
        )?;
    }
    Ok(())
}

fn publication_metadata(tx: &Tx<'_>, request_id: &str) -> rusqlite::Result<Option<Publication>> {
    tx.conn.query_row(
        "SELECT publication_json FROM cc_step_publication WHERE lineage_id = ?1 AND request_id = ?2",
        rusqlite::params![tx.lineage, request_id],
        |row| {
            let json: String = row.get(0)?;
            serde_json::from_str(&json).map_err(json_error)
        },
    ).optional()
}

fn publication_by_request(
    tx: &Tx<'_>,
    request_id: &str,
) -> rusqlite::Result<Result<Option<Publication>, Refusal>> {
    let Some(mut publication) = publication_metadata(tx, request_id)? else {
        return Ok(Ok(None));
    };
    let Some(envelope) = recipe::rebuild(tx, request_id)? else {
        return Ok(Err(Refusal::PublicationMismatch));
    };
    if digest_fields(&[&envelope]) != publication.envelope_digest {
        return Ok(Err(Refusal::PublicationMismatch));
    }
    publication.intent.envelope = envelope;
    Ok(Ok(Some(publication)))
}

#[path = "recipe.rs"]
mod recipe;

/// Updating dispatch status never rewrites the provider-request recipe or shared chunks.
fn save_publication(tx: &Tx<'_>, publication: &Publication, insert: bool) -> rusqlite::Result<()> {
    let stripped = Publication {
        intent: PublicationIntent {
            request_id: publication.intent.request_id.clone(),
            input_digest: publication.intent.input_digest.clone(),
            view: publication.intent.view.clone(),
            source_mids: publication.intent.source_mids.clone(),
            final_messages_digest: publication.intent.final_messages_digest.clone(),
            envelope: Vec::new(),
        },
        envelope_digest: publication.envelope_digest.clone(),
        answer_digests: publication.answer_digests.clone(),
        dispatch: publication.dispatch.clone(),
    };
    let encoded = serde_json::to_string(&stripped).map_err(json_error)?;
    if insert {
        tx.conn.execute(
            "INSERT INTO cc_step_publication (lineage_id, request_id, publication_json)
             VALUES (?1, ?2, ?3)",
            rusqlite::params![tx.lineage, publication.intent.request_id, encoded],
        )?;
        recipe::save(
            tx,
            &publication.intent.request_id,
            &publication.intent.envelope,
        )?;
    } else {
        tx.conn.execute(
            "UPDATE cc_step_publication SET publication_json = ?3
             WHERE lineage_id = ?1 AND request_id = ?2",
            rusqlite::params![tx.lineage, publication.intent.request_id, encoded],
        )?;
    }
    Ok(())
}

fn load_head(conn: &rusqlite::Connection, key: &str) -> rusqlite::Result<Option<Head>> {
    let encoded: Option<String> = conn
        .query_row(
            "SELECT state_json FROM cc_step_head WHERE conversation_key = ?1",
            [key],
            |row| row.get(0),
        )
        .optional()?;
    encoded
        .map(|encoded| serde_json::from_str(&encoded).map_err(json_error))
        .transpose()
}

fn save_head(conn: &rusqlite::Connection, key: &str, head: &Head) -> rusqlite::Result<()> {
    let encoded = serde_json::to_string(head).map_err(json_error)?;
    conn.execute(
        "INSERT INTO cc_step_head (conversation_key, state_json) VALUES (?1, ?2)
         ON CONFLICT(conversation_key) DO UPDATE SET state_json = excluded.state_json",
        rusqlite::params![key, encoded],
    )?;
    Ok(())
}

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}
