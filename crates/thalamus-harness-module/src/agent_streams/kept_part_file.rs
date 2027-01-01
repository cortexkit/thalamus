//! Offline display readers for the private copies made by a held-part save.

#[cfg(test)]
mod tests;

use super::door::{DoorError, Fragment, Transport};
use super::kept_parts::{self, HeldPart, KeptParts, SavedFile, Transcript};
use super::producer::Head;
use super::sources::Source;
use crate::compaction::{
    ANTHROPIC_SERIALIZER_PROFILE, GEMINI_SERIALIZER_PROFILE, OPENCODE2_SERIALIZER_PROFILE,
    PI_SERIALIZER_PROFILE,
};
use crate::neutral::antigravity::{StepIdEvidence, StepIdStyle, StepNames};
use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
use crate::runner::store::entry_codec::{anthropic, opencode2};
use crate::runner::store::harness_content::PiFound;
use crate::runner::{KeptPartFacts, KeptPartFileService, Runner};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Weak};
use tempfile::NamedTempFile;

pub(crate) struct Service(pub(crate) Weak<Runner>);

#[cfg(test)]
pub(crate) fn attach_without_backup(runner: &Arc<Runner>, root: &Path) {
    struct Absent;

    #[async_trait::async_trait]
    impl Transport for Absent {
        async fn call(&self, method: &str, _: Value) -> Result<Value, DoorError> {
            panic!("a runner without Backup and Restore called {method}");
        }
    }

    runner.start_kept_parts(
        root,
        super::door::Door::new(Arc::new(Absent)),
        Box::new(Service(Arc::downgrade(runner))),
    );
}

#[async_trait::async_trait]
impl KeptPartFileService for Service {
    async fn save(
        &self,
        files: &KeptParts<dyn Transport>,
        head: Head,
        part: HeldPart<'_>,
        sealed_prefix: bool,
    ) -> Result<SavedFile, DoorError> {
        save(files, self.0.upgrade(), head, part, sealed_prefix, None).await
    }
}

/// Save a part for `head`, which identifies the conversation that wrote it, not
/// necessarily the harness that a moved chat is using today.
async fn save<T: Transport + ?Sized>(
    files: &KeptParts<T>,
    runner: Option<Arc<Runner>>,
    head: Head,
    part: HeldPart<'_>,
    sealed_prefix: bool,
    attested_step_ids: Option<StepIdStyle>,
) -> Result<SavedFile, DoorError> {
    let title = match head.harness.as_str() {
        PI => "Pi",
        CLAUDE_CODE => "Claude Code",
        OPENCODE2 => "OpenCode 2",
        ANTIGRAVITY => "Antigravity",
        _ => return Err(unavailable("this harness has no kept-part reader")),
    };
    let lifetime = part.lifetime.to_owned();
    files
        .save(
            part,
            title,
            sealed_prefix,
            move |dir, spool, row, transcript| {
                let facts = runner
                    .as_ref()
                    .map(|runner| {
                        runner.kept_part_facts(&head.session_ref, &head.harness, &lifetime)
                    })
                    .transpose()?;
                let mut render = Render { transcript, facts };
                match head.harness.as_str() {
                    PI => render.pi(dir, spool, row, &head),
                    CLAUDE_CODE => render.claude(dir, spool, row, &head),
                    OPENCODE2 => render.opencode(dir, spool, row, &head),
                    ANTIGRAVITY => render.antigravity(dir, spool, row, &head, attested_step_ids),
                    _ => unreachable!("checked the harness before starting the save"),
                }
            },
        )
        .await
}

struct Render<'a, 'b> {
    transcript: &'a mut Transcript,
    facts: Option<KeptPartFacts<'b>>,
}

impl Render<'_, '_> {
    fn message(
        &mut self,
        profile: &str,
        mid: &str,
        at: Option<i64>,
        body: &Value,
    ) -> Result<(), DoorError> {
        self.message_with_names(profile, mid, at, body, &BTreeMap::new(), 0)
    }

    fn message_with_names(
        &mut self,
        profile: &str,
        mid: &str,
        at: Option<i64>,
        body: &Value,
        native: &BTreeMap<String, String>,
        image_refs: usize,
    ) -> Result<(), DoorError> {
        let (mut row, labels) = if let Some(facts) = &self.facts {
            if facts.excludes(mid) {
                return Ok(());
            }
            let projected = facts.project(profile, mid, body)?;
            (projected.row, projected.labels)
        } else {
            (Transcript::project(profile, body)?, BTreeMap::new())
        };
        for call in row.tool_calls_mut() {
            if let Some(name) = native.get(&call.tool_call_id) {
                call.name.clone_from(name);
            }
        }
        self.transcript
            .append_with_image_refs(
                &row,
                at,
                |call| labels.get(call).map(String::as_str),
                image_refs,
            )
            .map_err(write_error)
    }

    fn pi(
        &mut self,
        dir: &Path,
        spool: NamedTempFile,
        row: &Fragment,
        head: &Head,
    ) -> Result<(), DoorError> {
        let file = kept_parts::rebuild_file(dir, spool, row, head)?;
        let mut journal = thalamus_harness_pi::content::Journal::new(file.path(), &head.native);
        // The active path and edits are indexed by offset. Only the body and its
        // last edit are loaded while a message is projected.
        let (ids, _) = journal.newest_ids(usize::MAX).map_err(unavailable)?;
        for id in ids.into_iter().rev() {
            let Some(found) = journal.entries(&[&id]).map_err(unavailable)?.remove(&id) else {
                return Err(unavailable(
                    "an indexed entry is absent from the rebuilt journal",
                ));
            };
            if PiFound::is_message(&found.entry) {
                let at = found.entry["timestamp"]
                    .as_str()
                    .and_then(|time| time.parse::<jiff::Timestamp>().ok())
                    .map(|time| time.as_millisecond());
                let body = PiFound {
                    entry: found.entry,
                    last_edit: found.last_edit,
                }
                .served()
                .map_err(unavailable)?;
                self.message(PI_SERIALIZER_PROFILE, &id, at, &body)?;
            }
        }
        Ok(())
    }

    fn claude(
        &mut self,
        dir: &Path,
        spool: NamedTempFile,
        row: &Fragment,
        head: &Head,
    ) -> Result<(), DoorError> {
        let file = kept_parts::rebuild_file(dir, spool, row, head)?;
        let Source::File { path } = &head.source else {
            return Err(unavailable(
                "the Claude Code session did not name a journal",
            ));
        };
        use crate::claude_code::journal::{held_continuation, Journal};
        let rules = self
            .facts
            .as_ref()
            .and_then(KeptPartFacts::host_text_rules)
            .unwrap_or(held_continuation::SINCE);
        let mut journal = Journal::for_kept_part(file.path().to_owned(), path, rules);
        journal.refresh().map_err(unavailable)?;
        for item in journal.kept_part_rows().map_err(unavailable)? {
            let crate::claude_code::journal::KeptPartRow {
                body: item,
                tool_names,
            } = item.map_err(unavailable)?;
            // The chat doesn't show these either. A model can say the same words, but only
            // Claude Code's own rows name no model.
            if item["model"].is_null() && anthropic::reads_as_unspoken(&item["message"]) {
                continue;
            }
            let mid = item["id"]
                .as_str()
                .ok_or_else(|| unavailable("the journal entry has no id"))?;
            self.message_with_names(
                ANTHROPIC_SERIALIZER_PROFILE,
                mid,
                item["time"]["created"].as_i64(),
                &item["message"],
                &tool_names,
                0,
            )?;
        }
        Ok(())
    }

    fn opencode(
        &mut self,
        dir: &Path,
        spool: NamedTempFile,
        row: &Fragment,
        head: &Head,
    ) -> Result<(), DoorError> {
        kept_parts::visit_records(dir, spool, row, head, |record| {
            // Idle, background and checkpoint rows are not conversation messages.
            if opencode2::model_role(&record).is_some() {
                let mid = record["id"]
                    .as_str()
                    .ok_or_else(|| unavailable("a native record has no id"))?;
                self.message(
                    OPENCODE2_SERIALIZER_PROFILE,
                    mid,
                    record["time"]["created"].as_i64(),
                    &record,
                )?;
            }
            Ok(())
        })
    }

    fn antigravity(
        &mut self,
        dir: &Path,
        spool: NamedTempFile,
        row: &Fragment,
        head: &Head,
        attested_step_ids: Option<StepIdStyle>,
    ) -> Result<(), DoorError> {
        use crate::antigravity::backup;

        let (file, host_facts) = kept_parts::rebuild_journal(dir, spool, row, head)?;
        let native = uuid::Uuid::parse_str(&head.native).map_err(unavailable)?;
        let mut evidence = StepIdEvidence::new(native);
        if let Some(facts) = &self.facts {
            facts.visit_step_ids(|id| evidence.observe(id))?;
        }
        let names = evidence.names(attested_step_ids);
        // Native rules still apply if the local runner's IDs cannot be matched
        // to these step numbers without guessing.
        if names.is_none() {
            self.facts = None;
        }
        let excluded: std::collections::BTreeSet<_> = self
            .facts
            .iter()
            .flat_map(KeptPartFacts::excluded_host_messages)
            .cloned()
            .collect();
        let journal = backup::kept_part_journal(
            file,
            &host_facts,
            &head.native,
            names.unwrap_or_else(StepNames::plain),
        )
        .map_err(unavailable)?
        .leaving_out(Arc::new(move || Ok(excluded.clone())));
        for item in journal.kept_part_rows().map_err(unavailable)? {
            let (item, image_refs) = item.map_err(unavailable)?;
            let mid = item["id"]
                .as_str()
                .ok_or_else(|| unavailable("the journal step has no id"))?;
            let names = item["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|part| {
                    let call = part.get("functionCall")?;
                    Some((call["id"].as_str()?.into(), call["name"].as_str()?.into()))
                })
                .collect();
            self.message_with_names(
                GEMINI_SERIALIZER_PROFILE,
                mid,
                item["createdAt"].as_i64(),
                &item,
                &names,
                image_refs,
            )?;
        }
        Ok(())
    }
}

fn unavailable(error: impl std::fmt::Display) -> DoorError {
    DoorError::new("unavailable", error.to_string())
}

fn write_error(error: std::io::Error) -> DoorError {
    let code = if error.kind() == std::io::ErrorKind::StorageFull {
        "storage_full"
    } else {
        "unavailable"
    };
    DoorError::new(code, error.to_string())
}
