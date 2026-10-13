use cortexkit_store::StorageDescriptor;
use rusqlite::OptionalExtension;

use super::*;

impl StepLedger {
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
            actors: Mutex::new(HashMap::new()),
        })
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
        actor.edit(|_| Ok(()))?;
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
        actor.edit(|_| Ok(()))?;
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
        held.actor().edit(|_| Ok(()))?;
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
                    fork: 0,
                };
                save_head(conn, conversation_key, &head)?;
                Ok(Ok(head))
            })?
            .map_err(Error::Refused)
    }

    /// Move a key to a fresh lineage after its served history diverged from immutable
    /// ingest. Only the lineage the caller observed may be moved, so two racing turns
    /// cannot fork twice for one divergence.
    pub fn fork(&self, from: &Scope) -> Result<Scope, Error> {
        self.store
            .with_conn_fenced(|conn| {
                let Some(head) = load_head(conn, &from.conversation_key)? else {
                    return Ok(Err(Refusal::ScopeMismatch));
                };
                if head.project != from.project || head.fork != from.epoch {
                    return Ok(Err(Refusal::ScopeMismatch));
                }
                let Some(fork) = head.fork.checked_add(1) else {
                    return Ok(Err(Refusal::ExhaustedOrdinal));
                };
                let head = Head {
                    project: head.project,
                    fork,
                };
                save_head(conn, &from.conversation_key, &head)?;
                Ok(Ok(Scope {
                    project: head.project,
                    conversation_key: from.conversation_key.clone(),
                    epoch: fork,
                }))
            })?
            .map_err(Error::Refused)
    }
}

impl LineageActor<'_> {
    pub fn lineage_id(&self) -> String {
        self.scope.lineage_id()
    }

    pub fn scope(&self) -> &Scope {
        self.scope
    }

    pub fn lane(&self) -> Result<LaneState, Error> {
        self.edit(|state| Ok(state.lane.clone()))
    }

    /// Edit the lane state in the lineage's own transaction. A refusal leaves it
    /// unchanged.
    pub fn update_lane<T>(
        &self,
        action: impl FnOnce(&mut LaneState) -> Result<T, Refusal>,
    ) -> Result<T, Error> {
        self.edit(|state| action(&mut state.lane))
    }

    /// Drop every publication except `keep`. A publication holds the whole provider
    /// envelope, and the row is rewritten on every edit, so finished ones must not
    /// accumulate for the life of the conversation.
    pub fn retire_publications_except(&self, keep: &str) -> Result<(), Error> {
        self.edit(|state| {
            state
                .publications
                .retain(|request_id, _| request_id == keep);
            Ok(())
        })
    }

    fn edit<T>(
        &self,
        action: impl FnOnce(&mut LineageState) -> Result<T, Refusal>,
    ) -> Result<T, Error> {
        self.ledger
            .store
            .with_conn_fenced(|conn| {
                let mut state = load(conn, self.scope)?;
                if state.scope != *self.scope {
                    return Ok(Err(Refusal::ScopeMismatch));
                }
                let result = action(&mut state);
                // Refused candidates cannot advance a high-water mark or replace bytes.
                if result.is_ok() {
                    save(conn, &state)?;
                }
                Ok(result)
            })?
            .map_err(Error::Refused)
    }

    pub fn next_ordinal(&self) -> Result<u64, Error> {
        self.edit(|state| Ok(state.next_ordinal))
    }

    pub fn sources(&self) -> Result<Vec<SourceMessage>, Error> {
        self.edit(|state| {
            let mut sources: Vec<_> = state.sources.values().cloned().collect();
            sources.sort_by_key(|source| source.ordinal);
            Ok(sources)
        })
    }

    pub fn admit(&self, source: SourceMessage) -> Result<Admission, Error> {
        self.edit(|state| admit(state, source))
    }

    /// Import only untagged originals with exact legacy identity evidence. Require
    /// every active pin; displaced pins may be omitted when their originals are lost.
    /// Omitted retired ordinals stay reserved by the imported high-water mark.
    pub fn import_mid(&self, originals: &[ImportMessage]) -> Result<(), Error> {
        self.ledger
            .store
            .with_conn_fenced(|conn| {
                let mut state = load(conn, self.scope)?;
                let (pins, history, next) =
                    crate::mid::store::import_snapshot_in_conn(conn, &self.scope.conversation_key)?;
                let result = (|| {
                    if state.scope != *self.scope {
                        return Err(Refusal::ScopeMismatch);
                    }
                    if pins.is_empty() && history.is_empty() {
                        return Err(Refusal::InvalidImport);
                    }
                    if pins.iter().any(|pin| {
                        !originals.iter().any(|original| {
                            original.source.mid == crate::mid::mid_for_ordinal(pin.ordinal)
                                && original.source.ordinal == pin.ordinal
                        })
                    }) {
                        return Err(Refusal::InvalidImport);
                    }
                    // Re-imports are idempotent, but importing after fresh admissions is
                    // not a way to lower the allocation floor or overwrite a source.
                    if state.next_ordinal > next {
                        return Err(Refusal::InvalidImport);
                    }
                    for original in originals {
                        let source = &original.source;
                        let valid_active = pins.iter().any(|pin| {
                            crate::mid::mid_for_ordinal(pin.ordinal) == source.mid
                                && pin.ordinal == source.ordinal
                                && pin.identity_fp.as_deref()
                                    == Some(original.legacy_identity_fp.as_str())
                        });
                        let valid_history = history.iter().any(|pin| {
                            crate::mid::mid_for_ordinal(pin.ordinal) == source.mid
                                && pin.ordinal == source.ordinal
                                && pin.identity_fp == original.legacy_identity_fp
                        });
                        if !valid_active && !valid_history {
                            return Err(Refusal::InvalidImport);
                        }
                        if let Some(known) = state.sources.get(&source.mid) {
                            if known.ordinal != source.ordinal || known.ingest != source.ingest {
                                return Err(Refusal::IdentityMismatch);
                            }
                        } else {
                            if state
                                .sources
                                .values()
                                .any(|known| known.ordinal == source.ordinal)
                            {
                                return Err(Refusal::OrdinalReuse);
                            }
                            state.sources.insert(source.mid.clone(), source.clone());
                        }
                    }
                    state.next_ordinal = next;
                    Ok(())
                })();
                if result.is_ok() {
                    save(conn, &state)?;
                }
                Ok(result)
            })?
            .map_err(Error::Refused)
    }

    /// Persist the original correlation fence before invoking Magic Context's hook.
    /// Recovery resumes this request instead of allocating a second set of tags.
    pub fn begin_step(&self, fence: StepFence) -> Result<StepRecord, Error> {
        self.edit(|state| {
            if !state.sources.contains_key(&fence.source_mid) {
                return Err(Refusal::UnknownSource);
            }
            if let Some(known) = state.steps.get(&fence.source_mid) {
                if known.fence != fence {
                    return Err(Refusal::FenceMismatch);
                }
                return Ok(known.clone());
            }
            if state
                .steps
                .values()
                .any(|step| step.fence.request_id == fence.request_id)
            {
                return Err(Refusal::FenceMismatch);
            }
            if fence.parts.is_empty()
                || fence
                    .parts
                    .iter()
                    .enumerate()
                    .any(|(index, part)| part.is_empty() || fence.parts[..index].contains(part))
            {
                return Err(Refusal::PartialOutcome);
            }
            let record = StepRecord {
                fence,
                answer: None,
            };
            state
                .steps
                .insert(record.fence.source_mid.clone(), record.clone());
            Ok(record)
        })
    }

    pub fn steps(&self) -> Result<Vec<StepRecord>, Error> {
        self.edit(|state| Ok(state.steps.values().cloned().collect()))
    }

    /// Freeze the whole message's operations and tag references before publication.
    /// A later attempt returns the original FrozenAnswer even if a caller has
    /// recomputed operations or allocated different tag references.
    pub fn freeze_step(
        &self,
        fence: &StepFence,
        answer: FrozenAnswer,
    ) -> Result<FrozenAnswer, Error> {
        self.edit(|state| {
            let record = state
                .steps
                .get_mut(&fence.source_mid)
                .ok_or(Refusal::UnknownSource)?;
            if record.fence != *fence {
                return Err(Refusal::FenceMismatch);
            }
            if let Some(frozen) = &record.answer {
                return Ok(frozen.clone());
            }
            if let MessageOutcome::Applied(subjects) = &answer.outcome {
                if subjects
                    .iter()
                    .map(|subject| &subject.part)
                    .collect::<Vec<_>>()
                    != fence.parts.iter().collect::<Vec<_>>()
                {
                    return Err(Refusal::PartialOutcome);
                }
            }
            record.answer = Some(answer.clone());
            Ok(answer)
        })
    }

    pub fn prepare_publication(&self, intent: PublicationIntent) -> Result<Publication, Error> {
        self.edit(|state| {
            if let Some(known) = state.publications.get(&intent.request_id) {
                if known.intent != intent {
                    return Err(Refusal::PublicationMismatch);
                }
                return Ok(known.clone());
            }
            let mut answer_digests = Vec::new();
            for mid in &intent.source_mids {
                if !state.sources.contains_key(mid) {
                    return Err(Refusal::UnknownSource);
                }
                let answer = state
                    .steps
                    .get(mid)
                    .and_then(|step| step.answer.as_ref())
                    .ok_or(Refusal::UnfrozenSource)?;
                answer_digests.push(digest_fields(&[&answer.wire]));
            }
            let publication = Publication {
                envelope_digest: digest_fields(&[&intent.envelope]),
                answer_digests,
                intent,
                dispatch: DispatchState::Prepared,
            };
            state
                .publications
                .insert(publication.intent.request_id.clone(), publication.clone());
            Ok(publication)
        })
    }

    pub fn publication(&self, request_id: &str) -> Result<Option<Publication>, Error> {
        self.edit(|state| Ok(state.publications.get(request_id).cloned()))
    }

    /// Call only after dispatch reached the provider, not when an intent was made.
    pub fn record_dispatched(&self, request_id: &str, envelope_digest: &str) -> Result<(), Error> {
        self.edit(|state| {
            let publication = state
                .publications
                .get_mut(request_id)
                .ok_or(Refusal::PublicationMismatch)?;
            if publication.envelope_digest != envelope_digest {
                return Err(Refusal::PublicationMismatch);
            }
            if publication.dispatch == DispatchState::Prepared {
                publication.dispatch = DispatchState::Dispatched;
            }
            Ok(())
        })
    }

    pub fn record_terminal(&self, request_id: &str, terminal: Vec<u8>) -> Result<(), Error> {
        self.edit(|state| {
            let publication = state
                .publications
                .get_mut(request_id)
                .ok_or(Refusal::PublicationMismatch)?;
            match &publication.dispatch {
                DispatchState::Prepared => return Err(Refusal::NotDispatched),
                DispatchState::Terminal(known) if *known != terminal => {
                    return Err(Refusal::PublicationMismatch)
                }
                _ => {}
            }
            publication.dispatch = DispatchState::Terminal(terminal);
            Ok(())
        })
    }
}

fn admit(state: &mut LineageState, source: SourceMessage) -> Result<Admission, Refusal> {
    if let Some(known) = state.sources.get(&source.mid) {
        if known.ordinal != source.ordinal || known.ingest != source.ingest {
            return Err(Refusal::IdentityMismatch);
        }
        return Ok(Admission {
            source: known.clone(),
            newly_admitted: false,
        });
    }
    if source.ordinal < state.next_ordinal {
        return Err(Refusal::OrdinalReuse);
    }
    if source.ordinal != state.next_ordinal {
        return Err(Refusal::OrdinalReuse);
    }
    let next = source
        .ordinal
        .checked_add(1)
        .ok_or(Refusal::ExhaustedOrdinal)?;
    state.sources.insert(source.mid.clone(), source.clone());
    state.next_ordinal = next;
    Ok(Admission {
        source,
        newly_admitted: true,
    })
}

fn load(conn: &rusqlite::Connection, scope: &Scope) -> rusqlite::Result<LineageState> {
    let encoded: Option<String> = conn
        .query_row(
            "SELECT state_json FROM cc_step_lineage WHERE lineage_id = ?1",
            [scope.lineage_id()],
            |row| row.get(0),
        )
        .optional()?;
    encoded
        .map(|encoded| serde_json::from_str(&encoded).map_err(json_error))
        .unwrap_or_else(|| Ok(LineageState::new(scope.clone())))
}

fn save(conn: &rusqlite::Connection, state: &LineageState) -> rusqlite::Result<()> {
    let encoded = serde_json::to_string(state).map_err(json_error)?;
    conn.execute(
        "INSERT INTO cc_step_lineage (lineage_id, state_json) VALUES (?1, ?2)
         ON CONFLICT(lineage_id) DO UPDATE SET state_json = excluded.state_json",
        rusqlite::params![state.scope.lineage_id(), encoded],
    )?;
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
