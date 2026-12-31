//! A session's call keys for the MCP tool server (`crate::claude_code::mcp::CallKeys`).

use super::*;

pub(super) async fn tool_position(
    session: &Session,
    mid: &str,
    call: &str,
) -> Option<crate::runner::host::ToolPosition> {
    // The gateway can key an MCP call just before Claude Code writes its journal row.
    let deadline = Instant::now() + JOURNAL_WAIT;
    loop {
        let journal = session.refreshed_journal().await.ok()?;
        if let Some(position) = journal.tool_position(mid, call).ok()? {
            return Some(position);
        }
        drop(journal);
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(KEY_POLL).await;
    }
}

impl Session {
    /// Only observations that the journal can't answer still need the gateway's copy.
    /// Remove individual holders, not the whole id: another response may use the same id.
    pub(super) fn forget_journalled_tool_uses(&self, journal: &Journal) {
        self.tool_uses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|call, holders| {
                holders.retain(|message| !journal.has_tool_use_holder(call, message));
                !holders.is_empty()
            });
    }

    /// Keep the newest messages of the request that `reply` of run `run` answered, until the
    /// session file says which messages of the chat they are ([`Self::place_replies`]).
    pub(super) fn note_request_tail(
        &self,
        run: &str,
        reply: &str,
        tail: crate::claude_code::journal::RequestTail,
    ) {
        let mut waiting = self
            .unplaced_replies
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if waiting.len() == UNPLACED_REPLIES_KEPT {
            waiting.pop_front();
        }
        waiting.push_back(UnplacedReply {
            run: run.to_owned(),
            reply: reply.to_owned(),
            tail,
        });
    }

    /// Tell the runner which messages the replies saw whose requests `journal` now holds.
    pub(super) fn place_replies(&self, runner: &crate::runner::Runner, journal: &Journal) {
        self.unplaced_replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|waiting| {
                let Ok(Some(users)) = journal.answer_check_through(&waiting.tail) else {
                    return true;
                };
                runner.answer_check_reply(&self.reference, &waiting.run, &waiting.reply, users);
                false
            });
    }
}

/// A session's call keys ([`crate::claude_code::mcp::CallKeys`]): a call's key is the provider message
/// id of the response that made its `tool_use` id, as the gateway saw the response
/// stream, or, with that lost (a module restart), as the session file holds it.
pub(super) struct SessionKeys {
    pub(super) session: Weak<Session>,
    pub(super) host: Weak<ClaudeCodeHost>,
}

impl SessionKeys {
    /// The responses known to have made `tool_use`: those the gateway saw, and the
    /// answers the session file holds.
    pub(super) async fn holders(
        session: &Session,
        tool_use: &str,
    ) -> std::collections::BTreeSet<String> {
        let mut holders = session
            .tool_uses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(tool_use)
            .cloned()
            .unwrap_or_default();
        // An unreadable file doesn't erase the holders already indexed. They identify
        // recorded calls for replay; a new call still needs a successful result check.
        let journal = session.journal.clone().lock_owned().await;
        if let Ok((journal, _)) = Journal::refresh_locked(journal).await {
            holders.extend(journal.tool_use_holders(tool_use));
        }
        holders
    }
}

#[async_trait]
impl crate::claude_code::mcp::CallKeys for SessionKeys {
    /// Claude Code writes a response's rows within moments of streaming it, so a
    /// `tool_use` id no response is known to hold is looked for in the file for as long
    /// as a model request may go without its journal entry ([`JOURNAL_WAIT`]).
    async fn key(&self, tool_use: &str) -> Result<String, crate::claude_code::mcp::Unkeyed> {
        let deadline = Instant::now() + JOURNAL_WAIT;
        loop {
            let Some(session) = self.session.upgrade() else {
                return Err(crate::claude_code::mcp::Unkeyed::NotFound);
            };
            let mut holders = Self::holders(&session, tool_use).await.into_iter();
            drop(session);
            match (holders.next(), holders.next()) {
                (Some(_), Some(_)) => return Err(crate::claude_code::mcp::Unkeyed::Ambiguous),
                (Some(message), None) => return Ok(format!("{message}/{tool_use}")),
                (None, _) if Instant::now() >= deadline => {
                    return Err(crate::claude_code::mcp::Unkeyed::NotFound)
                }
                (None, _) => tokio::time::sleep(KEY_POLL).await,
            }
        }
    }

    async fn result_stored(&self, key: &str) -> Result<bool, ()> {
        let (message, tool_use) = key.split_once('/').ok_or(())?;
        let session = self.session.upgrade().ok_or(())?;
        let journal = session.refreshed_journal().await.map_err(|_| ())?;
        journal
            .stored_result(message, tool_use)
            .map(|stored| stored.is_some())
            .map_err(|_| ())
    }

    /// The tools of the plan change the host puts on the session's process, while it does
    /// ([`ClaudeCodeHost::install_tools`]).
    fn listing(&self) -> Option<Vec<Value>> {
        let session = self.session.upgrade()?;
        let installing = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()?;
        #[cfg(test)]
        if installing.stale {
            return installing.previous.as_array().cloned();
        }
        installing.tools.as_array().cloned()
    }

    fn step_of(&self, key: &str) -> Option<u64> {
        let (message, _) = key.split_once('/')?;
        let session = self.session.upgrade()?;
        let step = session
            .steps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .numbered
            .get(message)
            .copied();
        step
    }

    fn submit_order(&self, key: &str) -> Option<crate::runner::structured::SubmitOrder> {
        self.order_of(key)
    }

    fn accepted_submit(&self, key: &str) {
        self.counted_submit(key);
    }

    /// The call `key` names is about to run: its answer is stored as soon as Claude Code
    /// has written it, while the call runs ([`store_when_written`]).
    fn dispatched(&self, key: &str) {
        let (Some((message, _)), Some(session)) = (key.split_once('/'), self.session.upgrade())
        else {
            return;
        };
        await_answer(&self.host, &session, message);
    }

    /// Kept with the run's steps, with the time the gate refused it.
    fn refused_at_step_limit(&self, key: &str, content: &Value) {
        let (Some(session), Some(host)) = (self.session.upgrade(), self.host.upgrade()) else {
            return;
        };
        let refusal = crate::runner::host::StepLimitRefusal {
            at_ms: host.now_ms(),
            content: content.clone(),
        };
        session
            .steps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .refused
            .insert(key.to_owned(), refusal);
    }
}
