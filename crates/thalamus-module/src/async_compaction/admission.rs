//! Assign tags from immutable ingest, then freeze the model-facing bytes once.
//! Views never reassign these numbers or reconstruct previously served messages.

use super::Error;
use crate::cc_step_codec::{self, PathStep};
use serde_json::{value::RawValue, Value};
use thalamus_core::mid::cc_step_state::{
    FrozenAnswer, LineageActor, MessageOutcome, SourceMessage, StepFence, SubjectOutcome,
    ViewGeneration,
};
use thalamus_runner_core::{part_digest, NewPart, PartKind, TagLedger};

pub fn session_string(session: &str, agent: Option<&str>) -> String {
    agent.map_or_else(|| session.to_string(), |agent| format!("{session}/{agent}"))
}

/// Source and tag metadata become visible in the same SQLite commit. Recovered
/// served records require their original addresses; missing metadata needs the
/// explicit state-loss transition instead of silently allocating new numbers.
pub fn admit(
    actor: &LineageActor<'_>,
    ledger: &TagLedger,
    reference: &str,
    source: SourceMessage,
    at_ms: i64,
) -> Result<thalamus_core::mid::cc_step_state::Admission, Error> {
    let parts = parts(&source)?;
    let frozen = actor
        .step_record(&source.mid)
        .map_err(|e| Error(e.to_string()))?
        .is_some_and(|r| r.answer.is_some());
    actor
        .admit_atomic(source, at_ms, |conn, source, new| {
            for part in &parts {
                let digest = part_digest(&part.content);
                ledger
                    .assign_in_transaction(
                        conn,
                        reference,
                        &actor.lineage_id(),
                        NewPart {
                            mid: &source.mid,
                            part: part.index,
                            kind: &part.kind,
                            digest: &digest,
                            content: &part.content,
                        },
                        !new || frozen,
                    )
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            }
            // A descriptors read serves this record and never decodes the message again.
            if new {
                crate::runner_read::media::admit(
                    conn,
                    &actor.lineage_id(),
                    source.ordinal,
                    &source.provenance,
                );
            }
            Ok(())
        })
        .map_err(|e| Error(e.to_string()))
}

pub struct NativePart {
    pub index: u32,
    pub bytes: String,
    pub content: String,
    pub kind: PartKind,
}

pub fn parts(source: &SourceMessage) -> Result<Vec<NativePart>, Error> {
    #[derive(serde::Deserialize)]
    struct Message<'a> {
        #[serde(borrow)]
        content: &'a RawValue,
    }
    let message: Message<'_> =
        serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))?;
    let raw: Vec<&RawValue> = if message.content.get().starts_with('[') {
        serde_json::from_str(message.content.get()).map_err(|e| Error(e.to_string()))?
    } else {
        vec![message.content]
    };
    raw.into_iter()
        .enumerate()
        .map(|(at, raw)| {
            let value: Value = serde_json::from_str(raw.get()).map_err(|e| Error(e.to_string()))?;
            let kind = if value.is_string() {
                PartKind::TEXT
            } else {
                match value["type"].as_str() {
                    Some("text") => PartKind::TEXT,
                    Some("tool_use") => PartKind::TOOL_CALL,
                    Some("tool_result") => PartKind::TOOL_RESULT,
                    Some("thinking" | "redacted_thinking") => PartKind::REASONING,
                    Some("image" | "document") => PartKind::MEDIA,
                    Some(kind) => kind,
                    None => "unknown",
                }
            };
            let content = if kind == PartKind::TEXT {
                value
                    .as_str()
                    .or_else(|| value["text"].as_str())
                    .ok_or_else(|| Error("text part has no text".into()))?
                    .to_string()
            } else {
                raw.get().to_string()
            };
            Ok(NativePart {
                index: u32::try_from(at).map_err(|_| Error("too many message parts".into()))?,
                bytes: raw.get().to_string(),
                content,
                kind: PartKind::new(kind).map_err(|e| Error(e.to_string()))?,
            })
        })
        .collect()
}

pub fn assign(
    ledger: &TagLedger,
    reference: &str,
    lineage: &str,
    source: &SourceMessage,
) -> Result<Vec<thalamus_runner_core::TagRow>, Error> {
    let rows = ledger
        .message_rows(reference, &source.mid)
        .map_err(|e| Error(e.to_string()))?;
    for part in parts(source)? {
        let digest = part_digest(&part.content);
        if let Some(row) = rows.iter().find(|r| r.part == part.index) {
            if row.digest != digest || row.kind != part.kind {
                return Err(Error("retained tag part changed".into()));
            }
            continue;
        }
        ledger
            .assign(
                reference,
                lineage,
                NewPart {
                    mid: &source.mid,
                    part: part.index,
                    kind: &part.kind,
                    digest: &digest,
                    content: &part.content,
                },
            )
            .map_err(|e| Error(e.to_string()))?;
    }
    ledger
        .message_rows(reference, &source.mid)
        .map_err(|e| Error(e.to_string()))
}

pub fn freeze(
    actor: &LineageActor<'_>,
    ledger: &TagLedger,
    reference: &str,
    source: &SourceMessage,
) -> Result<(), Error> {
    let existing = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .find(|r| r.fence.source_mid == source.mid);
    freeze_record(actor, ledger, reference, source, existing)
}

pub fn freeze_all(
    actor: &LineageActor<'_>,
    ledger: &TagLedger,
    reference: &str,
    sources: &[SourceMessage],
) -> Result<(), Error> {
    let mut records: std::collections::HashMap<_, _> = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .map(|r| (r.fence.source_mid.clone(), r))
        .collect();
    for source in sources {
        freeze_record(
            actor,
            ledger,
            reference,
            source,
            records.remove(&source.mid),
        )?;
    }
    Ok(())
}

/// No deployed store contains synchronous step tags. Refuse test/replay stores
/// with those numbers rather than allocating a second, conflicting tag ledger.
pub fn legacy_sync_tags(
    actor: &LineageActor<'_>,
    ledger: &TagLedger,
    reference: &str,
) -> Result<bool, Error> {
    for record in actor.steps().map_err(|e| Error(e.to_string()))? {
        let tagged = record.answer.as_ref().is_some_and(|answer| {
            matches!(&answer.outcome, MessageOutcome::Applied(subjects) if subjects.iter().any(|subject| !subject.tags.is_empty()))
        });
        if tagged
            && ledger
                .message_rows(reference, &record.fence.source_mid)
                .map_err(|e| Error(e.to_string()))?
                .is_empty()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn freeze_record(
    actor: &LineageActor<'_>,
    ledger: &TagLedger,
    reference: &str,
    source: &SourceMessage,
    existing: Option<thalamus_core::mid::cc_step_state::StepRecord>,
) -> Result<(), Error> {
    if let Some(record) = existing.as_ref().filter(|r| r.answer.is_some()) {
        if record.fence.declaration_generation == "runner-tags/v1" {
            let rows = ledger
                .message_rows(reference, &source.mid)
                .map_err(|e| Error(e.to_string()))?;
            let expected = render_tags(source, &rows)?;
            if record
                .served
                .as_ref()
                .is_none_or(|served| served.bytes.as_bytes() != expected.get().as_bytes())
            {
                return Err(Error("stored admission tag bytes changed".into()));
            }
        }
        return Ok(());
    }
    let rows = assign(ledger, reference, &actor.lineage_id(), source)?;
    if rows.is_empty() {
        return Ok(());
    }
    let rendered = render_tags(source, &rows)?;
    let fence = existing.map(|r| r.fence).unwrap_or_else(|| StepFence {
        request_id: format!("{}-tags-{}", actor.lineage_id(), source.ordinal),
        source_mid: source.mid.clone(),
        input_digest: part_digest(std::str::from_utf8(&source.ingest).unwrap_or_default()),
        declaration_generation: "runner-tags/v1".into(),
        view: ViewGeneration {
            compaction_id: "initial".into(),
            version: 0,
        },
        parts: rows.iter().map(|r| r.part.to_string()).collect(),
    });
    actor
        .begin_step(fence.clone())
        .map_err(|e| Error(e.to_string()))?;
    actor
        .freeze_step_with_served(
            &fence,
            FrozenAnswer {
                wire: Vec::new(),
                outcome: MessageOutcome::Applied(
                    rows.iter()
                        .map(|r| SubjectOutcome {
                            part: r.part.to_string(),
                            operations: b"[]".to_vec(),
                            tags: vec![r.tag.to_string()],
                        })
                        .collect(),
                ),
            },
            Some(rendered.get().as_bytes().to_vec()),
        )
        .map_err(|e| Error(e.to_string()))?;
    Ok(())
}

/// Reconstruct only to verify a frozen record against immutable ingest and tag
/// assignments. Forwarding still uses the stored bytes, never this render copy.
fn render_tags(
    source: &SourceMessage,
    rows: &[thalamus_runner_core::TagRow],
) -> Result<Box<RawValue>, Error> {
    let raw: &RawValue =
        serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))?;
    let value: Value = serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))?;
    let scalar = value["content"].is_string();
    let mut rendered = raw.to_owned();
    let mut visible = Vec::new();
    for row in rows {
        let part = if scalar {
            &value["content"]
        } else {
            &value["content"][row.part as usize]
        };
        let text = part.as_str().or_else(|| part["text"].as_str());
        let plain_assistant = value["role"] == "assistant"
            && row.kind.as_str() == PartKind::TEXT
            && !cc_step_codec::carries_provider_state(part);
        let mut nonempty = text.is_some_and(|s| !s.is_empty());
        if plain_assistant {
            let text = text.ok_or_else(|| Error("assistant text part missing text".into()))?;
            let stripped = thalamus_runner_core::strip_model_tags(text);
            nonempty = !stripped.is_empty();
            if stripped != text {
                let path = if scalar {
                    vec![PathStep::Member("content")]
                } else {
                    vec![
                        PathStep::Member("content"),
                        PathStep::Index(row.part as usize),
                        PathStep::Member("text"),
                    ]
                };
                rendered = cc_step_codec::edit_text(&rendered, &path, &stripped)
                    .map_err(|e| Error(e.to_string()))?;
            }
        }
        let eligible = if row.kind.as_str() == PartKind::TOOL_RESULT {
            part["content"].as_str().is_some_and(|s| !s.is_empty())
                || part["content"]
                    .as_array()
                    .and_then(|a| a.iter().find(|p| p["type"] == "text"))
                    .and_then(|p| p["text"].as_str())
                    .is_some_and(|s| !s.is_empty())
        } else {
            row.kind.as_str() == PartKind::TEXT
                && nonempty
                && (value["role"] == "user" || plain_assistant)
        };
        if eligible {
            visible.push((row.part as usize, row.tag.number()));
        }
    }
    rendered = cc_step_codec::splice_admission_tags(&rendered, &visible)
        .map_err(|e| Error(e.to_string()))?;
    Ok(rendered)
}

/// A digest alone is mutable store data, not evidence that a cached payload is
/// unchanged. Replay checks the exact stored bytes and binds them to their MID.
pub fn served(actor: &LineageActor<'_>, source: &SourceMessage) -> Result<Box<RawValue>, Error> {
    let record = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .find(|r| r.fence.source_mid == source.mid);
    served_record(source, record)
}

pub fn served_all(
    actor: &LineageActor<'_>,
    sources: &[SourceMessage],
) -> Result<Vec<Box<RawValue>>, Error> {
    let mut records: std::collections::HashMap<_, _> = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .map(|r| (r.fence.source_mid.clone(), r))
        .collect();
    sources
        .iter()
        .map(|source| served_record(source, records.remove(&source.mid)))
        .collect()
}

fn served_record(
    source: &SourceMessage,
    record: Option<thalamus_core::mid::cc_step_state::StepRecord>,
) -> Result<Box<RawValue>, Error> {
    match record.and_then(|r| r.served) {
        Some(served) => {
            if served.digest
                != thalamus_core::mid::cc_step_state::ServedMessage::digest_for(
                    &source.mid,
                    served.bytes.as_bytes(),
                )
            {
                return Err(Error("served message digest mismatch".into()));
            }
            RawValue::from_string(served.bytes).map_err(|e| Error(e.to_string()))
        }
        None if parts(source)?.is_empty() => {
            serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))
        }
        None => Err(Error("served message missing".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};
    use std::sync::Arc;
    use thalamus_core::mid::cc_step_state::{Scope, StepLedger};
    fn store(dir: &std::path::Path) -> Arc<SqliteStore> {
        Arc::new(
            cortexkit_store::open_sqlite(&StorageDescriptor {
                module_id: "tag-freeze-tests".into(),
                storage_namespace: "tag-freeze-tests".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: dir.join("store.db").to_string_lossy().into_owned(),
                },
            })
            .unwrap(),
        )
    }
    fn scope() -> Scope {
        Scope {
            project: "/project".into(),
            conversation_key: "session".into(),
            epoch: 0,
        }
    }
    fn source(n: u64, bytes: &str) -> SourceMessage {
        SourceMessage::native(n, bytes.as_bytes().to_vec(), bytes.as_bytes().to_vec())
    }

    #[test]
    fn admission_tags_preserve_native_bytes_and_replay_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let original = r#"{ "role":"user", "content": [{"type":"text","text":"a\u0020b"},{"type":"text", "text":"second"}] }"#;
        let expected = r#"{ "role":"user", "content": [{"type":"text","text":"§1§ a\u0020b"},{"type":"text", "text":"§2§ second"}] }"#;
        let source = source(0, original);
        {
            let db = store(dir.path());
            let tags =
                TagLedger::from_shared(db.clone(), crate::high_water::test_handle(&db.clone()))
                    .unwrap();
            let ledger = StepLedger::from_shared(db).unwrap();
            ledger
                .with_actor(&scope(), |actor| {
                    actor.admit(source.clone())?;
                    freeze(actor, &tags, "reference", &source).unwrap();
                    assert_eq!(served(actor, &source).unwrap().get(), expected);
                    Ok(())
                })
                .unwrap();
        }
        let db = store(dir.path());
        let tags = TagLedger::from_shared(db.clone(), crate::high_water::test_handle(&db.clone()))
            .unwrap();
        let ledger = StepLedger::from_shared(db).unwrap();
        ledger
            .with_actor(&scope(), |actor| {
                freeze(actor, &tags, "reference", &source).unwrap();
                assert_eq!(served(actor, &source).unwrap().get(), expected);
                assert_eq!(tags.high_water("reference").unwrap(), 2);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn reply_tags_are_frozen_and_signed_parts_stay_exact() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = TagLedger::from_shared(db.clone(), crate::high_water::test_handle(&db.clone()))
            .unwrap();
        let ledger = StepLedger::from_shared(db).unwrap();
        let source = source(
            0,
            r#"{"role":"assistant","content":[{ "type":"thinking", "thinking":"verbatim", "signature":"sig" },{"type":"text","text":"§999§ reply"},{"type":"tool_use","id":"id","name":"tool","input":{"x":"§9§"}}]}"#,
        );
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let out = served(actor, &source).unwrap();
                assert!(out.get().contains(
                    r#"{ "type":"thinking", "thinking":"verbatim", "signature":"sig" }"#
                ));
                let value: Value = serde_json::from_str(out.get()).unwrap();
                assert_eq!(value["content"][1]["text"], "§2§ reply");
                assert_eq!(value["content"][2]["input"]["x"], "§9§");
                assert_eq!(
                    tags.resolve(
                        "reference",
                        thalamus_runner_core::Tag::parse("§2§").unwrap(),
                        None
                    )
                    .unwrap()
                    .text,
                    "§999§ reply"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn tool_result_uses_first_text_carrier_and_retained_mid_keeps_tag() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = TagLedger::from_shared(db.clone(), crate::high_water::test_handle(&db.clone()))
            .unwrap();
        let ledger = StepLedger::from_shared(db).unwrap();
        let source = source(
            0,
            r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"id","content":[{"type":"image","source":{}},{"type":"text","text":"result"},{"type":"text","text":"later"}]}]}"#,
        );
        let first = assign(&tags, "reference", "old", &source).unwrap();
        assert_eq!(assign(&tags, "reference", "new", &source).unwrap(), first);
        assert_eq!(first[0].part, 0);
        assert_eq!(first[0].kind.as_str(), PartKind::TOOL_RESULT);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let value: Value =
                    serde_json::from_str(served(actor, &source).unwrap().get()).unwrap();
                assert_eq!(value["content"][0]["content"][1]["text"], "§1§ result");
                assert_eq!(value["content"][0]["content"][2]["text"], "later");
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn changed_stored_tag_bytes_are_refused_before_replay() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = TagLedger::from_shared(db.clone(), crate::high_water::test_handle(&db.clone()))
            .unwrap();
        let ledger = StepLedger::from_shared(db.clone()).unwrap();
        let source = source(0, r#"{"role":"user","content":"hello"}"#);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                db.with_conn_fenced(|conn| {
                    conn.execute(
                        "UPDATE cc_step_record SET record_json=replace(record_json,'§1§','§9§')",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
                assert!(served(actor, &source).is_err());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn cited_assistant_text_keeps_provider_state_and_plain_text_gets_its_tag() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = TagLedger::from_shared(db.clone(), crate::high_water::test_handle(&db.clone()))
            .unwrap();
        let ledger = StepLedger::from_shared(db).unwrap();
        let original = r#"{"role":"assistant","content":[{"type":"text","text":"cited \u0078","citations":[{"type":"char_location","start_char_index":0,"end_char_index":5}]},{"type":"text","text":"plain"}]}"#;
        let source = source(0, original);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let bytes = served(actor, &source).unwrap();
                assert_eq!(
                    bytes.get(),
                    original.replace("\"text\":\"plain\"", "\"text\":\"§2§ plain\"")
                );
                Ok(())
            })
            .unwrap();
    }
}

#[cfg(test)]
mod replay_integrity_tests {
    use super::*;
    use std::sync::Arc;
    #[tokio::test]
    async fn rehashed_tag_bytes_cannot_replace_a_frozen_admission() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            cortexkit_store::open_sqlite(&cortexkit_store::StorageDescriptor {
                module_id: "tag-integrity".into(),
                storage_namespace: "tag-integrity".into(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: dir.path().join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        );
        let ledger = Arc::new(
            thalamus_core::mid::cc_step_state::StepLedger::from_shared(db.clone()).unwrap(),
        );
        let tags = TagLedger::from_shared(db.clone(), crate::high_water::test_handle(&db.clone()))
            .unwrap();
        let scope = thalamus_core::mid::cc_step_state::Scope {
            project: "/tmp".into(),
            conversation_key: "s".into(),
            epoch: 0,
        };
        let held = ledger.hold(scope).await.unwrap();
        let actor = held.actor();
        let source =
            SourceMessage::native(0, br#"{"role":"user","content":"hello"}"#.to_vec(), vec![]);
        actor.admit(source.clone()).unwrap();
        freeze(&actor, &tags, "reference", &source).unwrap();
        let mut record = actor.steps().unwrap().remove(0);
        let served = record.served.as_mut().unwrap();
        served.bytes = served.bytes.replace("§1§", "§9§");
        served.digest = thalamus_core::mid::cc_step_state::ServedMessage::digest_for(
            &source.mid,
            served.bytes.as_bytes(),
        );
        db.with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_step_record SET record_json=?1",
                [serde_json::to_string(&record).unwrap()],
            )?;
            Ok(())
        })
        .unwrap();
        assert!(freeze(&actor, &tags, "reference", &source)
            .unwrap_err()
            .to_string()
            .contains("stored admission tag bytes changed"));
    }
}
