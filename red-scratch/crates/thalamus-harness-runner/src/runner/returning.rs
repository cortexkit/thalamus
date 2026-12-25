//! Chats whose harness data are being brought back from the backup
//! ([`crate::agent_streams::bring_back`]), as the runner's callers meet them: every read and
//! send is refused with a code that may be repeated, and the chat somebody asks for goes
//! ahead of the others.

use super::{ops, Binding, Refusal, Runner};
use crate::agent_data::freeze::{Activity, Frozen, Returning};
use std::sync::{Arc, Mutex};

/// What a waiting chat still answers: the runner's own records of a send, and its deletion.
const ANSWERED: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::SESSION_RELEASE,
];

/// The waiting chats that somebody asked for, in that order.
#[derive(Default)]
pub(super) struct Asked {
    order: Mutex<Vec<String>>,
    wake: Arc<tokio::sync::Notify>,
}

impl Runner {
    /// Refuse `method` on a chat that is being brought back, and let that chat jump ahead.
    /// Asked before a host is started or a lock is taken. Any other chat pays one look into
    /// memory.
    pub(super) fn check_returning(&self, binding: &Binding, method: &str) -> Result<(), Refusal> {
        if ANSWERED.contains(&method) {
            return Ok(());
        }
        let Ok(reference) = binding.session_ref() else {
            return Ok(());
        };
        let gate = &self.store.cuts.gate;
        if gate.returning(&reference).is_none() {
            return Ok(());
        }
        let mut order = self.returning.order.lock().unwrap();
        if !order.contains(&reference) {
            order.push(reference.clone());
        }
        drop(order);
        self.returning.wake.notify_one();
        gate.check(&reference).map_err(Into::into)
    }

    /// Whether the chat's harness data are missing and still waited for. Nothing may write
    /// to its stream then.
    pub fn is_returning(&self, reference: &str) -> bool {
        self.store.cuts.gate.returning(reference).is_some()
    }

    /// Whether a move is bringing the waiting chat here, from its first `import` until it is
    /// activated or aborted.
    pub(crate) fn is_arriving(&self, reference: &str) -> bool {
        self.store.cuts.gate.arriving(reference)
    }

    /// The runner's store.
    pub(crate) fn db(&self) -> &cortexkit_store::SqliteStore {
        &self.store.cuts.db
    }

    pub(crate) fn returning_asked(&self) -> Vec<String> {
        self.returning.order.lock().unwrap().clone()
    }

    /// `reference`'s turn has come. Who still wants it asks again.
    pub(crate) fn returning_taken(&self, reference: &str) {
        let mut order = self.returning.order.lock().unwrap();
        order.retain(|asked| asked != reference);
    }

    pub(crate) fn returning_wake(&self) -> Arc<tokio::sync::Notify> {
        self.returning.wake.clone()
    }

    pub(crate) fn set_returning(&self, reference: &str, why: Returning) {
        self.store.cuts.gate.set_returning(reference, why);
    }

    /// Hold the chat for the work that writes its harness data back.
    pub(crate) fn enter_return(&self, reference: &str) -> Result<Activity, Refusal> {
        self.store
            .cuts
            .gate
            .enter_return(reference)
            .map_err(Into::into)
    }

    /// Close the listed chats, as opening the runner does.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn close_returning_for_test(&self) {
        for (session, why) in crate::agent_streams::bring_back::waiting(self.db()).unwrap() {
            self.store.cuts.gate.wait_for_test(&session, why);
        }
    }

    /// Put a record like that of the chat `like` into the store, as a restore from the backup
    /// does: chat `reference`, with its data missing at `content`, is in use on a computer
    /// named "Example".
    #[cfg(any(test, feature = "test-seams"))]
    pub fn restore_elsewhere_for_test(
        &self,
        like: &str,
        reference: &str,
        session: &str,
        content: super::store::harness_content::ContentLocator,
    ) {
        let mut record = self.session(like).unwrap().unwrap();
        record.session = session.to_owned();
        record.harness = content.harness().to_owned();
        let (_, native) = crate::agent_streams::sources::Source::of(&content).unwrap();
        record.launch.native_id = Some(thalamus_harness::contract::NativeSessionId(native));
        record.content = Some(content);
        record.host = None;
        record.launch.agent = Some("agent-1".into());
        let record = serde_json::to_string(&record).unwrap();
        self.db()
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_runner_session VALUES (?1,?2,1)",
                    [reference, &record],
                )?;
                tx.execute(
                    "INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms,reason)
                     VALUES (?1,'elsewhere',1,'Example')",
                    [reference],
                )
            })
            .unwrap();
        self.close_returning_for_test();
    }

    /// Whether a deletion may end the chat's wait now. It does so if it may.
    #[cfg(test)]
    pub(crate) fn may_delete_for_test(&self, reference: &str) -> bool {
        self.stop_returning(reference).is_ok()
    }

    /// Why a move of the chat keeps everything else out, if one does.
    pub(crate) fn moves(&self, reference: &str) -> Option<Frozen> {
        let refused = self.store.cuts.gate.check(reference).err()?;
        (!matches!(refused, Frozen::Returning(_))).then_some(refused)
    }

    /// The chat is deleted, so nobody waits for its data.
    pub(super) fn stop_returning(&self, reference: &str) -> Result<(), Refusal> {
        if self.store.cuts.gate.stop_returning(reference) {
            return Ok(());
        }
        Err(Frozen::Returning(Returning::Restoring).into())
    }

    /// The chat isn't waited for any more. It is recovered now, as after a restart: what its
    /// harness holds behind the index's last message is taken in.
    pub(crate) fn returned(&self, reference: &str) {
        self.store.cuts.gate.returned(reference);
        self.returning_taken(reference);
        self.observation_errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(reference);
        self.recover_again(reference);
    }
}
