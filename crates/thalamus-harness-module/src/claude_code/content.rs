use crate::runner::store::harness_content::{HarnessContent, Row};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

/// Claude Code: each message read back from the session file by its content hash, through
/// the request journal Claude Code keeps there ([`crate::claude_code::journal`]). The
/// reader follows the file as it grows: each read first takes in the lines appended since
/// the last one.
struct ClaudeCodeJournal {
    file: std::path::PathBuf,
    rules: u32,
    journal: Mutex<crate::claude_code::journal::Journal>,
}

/// A reader of the Claude Code session file `file`, for a session recorded with host-text
/// rules `rules`: from version 1 on it takes Claude Code's image notes out of every message
/// it reads, as the gateway takes them out of the session's model requests
/// ([`crate::claude_code::journal::image_note`]).
pub(crate) fn claude_code_journal(file: &std::path::Path, rules: u32) -> Arc<dyn HarnessContent> {
    Arc::new(ClaudeCodeJournal {
        file: file.to_owned(),
        rules,
        journal: Mutex::new(journal_of(file, rules)),
    })
}

/// The session file read by the same rules as its host reads it, so that both give a message the
/// same name. That holds for the last message of a turn that a restart cut, too: Claude Code sends
/// it with words of its own behind it from then on
/// ([`crate::claude_code::journal::restart_continuation`]).
fn journal_of(file: &std::path::Path, rules: u32) -> crate::claude_code::journal::Journal {
    crate::claude_code::journal::Journal::for_session(file, rules)
        .recognizing_restart_continuations(true)
}

impl HarnessContent for ClaudeCodeJournal {
    fn leaves_out(&self) -> bool {
        true
    }
    fn leave_out(&self, excluded: BTreeSet<String>) {
        let Ok(mut journal) = self.journal.lock() else {
            return;
        };
        if !journal.leave_out(excluded.iter().cloned()) {
            *journal = journal_of(&self.file, self.rules).leaving_out(excluded);
        }
    }
    #[cfg(test)]
    fn journal_read_bytes(&self) -> (u64, u64) {
        self.journal.lock().unwrap().read_bytes()
    }
    fn transcript_rows(
        &self,
        mids: &[&str],
        max_bytes: usize,
    ) -> Result<HashMap<String, Value>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        journal
            .transcript_rows_bounded(true, mids, max_bytes)
            .map_err(|error| error.to_string())
    }
    fn transcript(&self) -> Result<Vec<Value>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        journal
            .transcript(true, None)
            .map(Option::unwrap_or_default)
            .map_err(|error| error.to_string())
    }
    /// Reads only the rows after `after`.
    fn transcript_after(&self, after: Option<&str>) -> Result<Option<Vec<Row>>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        journal
            .transcript(true, after)
            .map(|rows| rows.map(|rows| rows.into_iter().map(Arc::new).collect()))
            .map_err(|error| error.to_string())
    }
    fn entry_facts(
        &self,
        mids: &[&str],
    ) -> Result<HashMap<String, crate::bridge::shim_v4::StepFacts>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        mids.iter()
            .map(|mid| {
                journal
                    .display_facts(mid)
                    .map(|facts| ((*mid).to_owned(), facts))
                    .map_err(|error| error.to_string())
            })
            .collect()
    }
    fn call_results(&self, mid: &str, calls: &[&str]) -> Result<HashMap<String, Value>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        let mut results = HashMap::new();
        for call in calls {
            if let Some(block) = journal
                .result_block(mid, call)
                .map_err(|error| error.to_string())?
            {
                results.insert((*call).to_owned(), block);
            }
        }
        Ok(results)
    }
    /// A message's host parts are the blocks Claude Code wrote into it
    /// ([`crate::claude_code::journal::Journal::host_blocks`]), keyed by their position in
    /// the served message, as its stored parts are.
    fn host_parts(
        &self,
        mids: &[&str],
    ) -> Result<HashMap<String, Vec<cortexkit_role_llm_runner::read::HostPart>>, String> {
        use cortexkit_role_llm_runner::read::HostPart;
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        let mut found = HashMap::new();
        for mid in mids {
            let blocks = journal
                .host_blocks(mid)
                .map_err(|error| error.to_string())?;
            if blocks.is_empty() {
                continue;
            }
            let parts = blocks
                .into_iter()
                .map(|block| {
                    let part = HostPart::new(block.index.to_string());
                    match block.code {
                        Some(code) => part.with_host_code(code),
                        None => part,
                    }
                })
                .collect();
            found.insert((*mid).to_owned(), parts);
        }
        Ok(found)
    }
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let mut journal = self.journal.lock().unwrap_or_else(|p| p.into_inner());
        journal
            .refresh()
            .map_err(|error| format!("harness store unreadable: {error}"))?;
        journal
            .bodies(mids)
            .map_err(|error| format!("harness store unreadable: {error}"))
    }
}
