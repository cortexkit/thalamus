//! The facts that outlines were answered with, kept in memory for the next question.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use cortexkit_role_llm_runner::outline::Fact;

use crate::runner::SessionRecord;

/// How many messages' facts are kept, of all chats together. One takes a few hundred bytes.
const AT_MOST: usize = 100_000;

/// The facts of the chats that were asked about last. A chat's facts are its own at one history
/// version, and only those that can't change any more are kept.
#[derive(Default)]
pub(in crate::runner) struct Kept(Mutex<Chats>);

#[derive(Default)]
struct Chats {
    chats: HashMap<String, Facts>,
    /// Counts the questions, so that the chat that waited longest for one makes room.
    asked: u64,
    held: usize,
}

struct Facts {
    version: (u64, String),
    asked: u64,
    facts: BTreeMap<u64, Fact>,
}

impl Kept {
    /// The facts of every message in `ordinals`, or `None` when one is missing.
    pub(super) fn get(
        &self,
        reference: &str,
        session: &SessionRecord,
        ordinals: Range<u64>,
    ) -> Option<Vec<Fact>> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        kept.asked += 1;
        let asked = kept.asked;
        let chat = kept.chats.get_mut(reference)?;
        if chat.version != (session.history_version, session.incarnation()) {
            return None;
        }
        chat.asked = asked;
        let wanted = (ordinals.end - ordinals.start) as usize;
        let found: Vec<Fact> = chat
            .facts
            .range(ordinals)
            .map(|(_, one)| one.clone())
            .collect();
        (found.len() == wanted).then_some(found)
    }

    /// Keep those of `facts` that lie before `settled`.
    pub(super) fn keep(
        &self,
        reference: &str,
        session: &SessionRecord,
        settled: u64,
        facts: &[Fact],
    ) {
        let version = (session.history_version, session.incarnation());
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = &mut *kept;
        if kept
            .chats
            .get(reference)
            .is_some_and(|chat| chat.version != version)
        {
            kept.forget(reference);
        }
        let chat = kept.chats.entry(reference.to_owned()).or_insert(Facts {
            version,
            asked: kept.asked,
            facts: BTreeMap::new(),
        });
        for fact in facts.iter().filter(|fact| fact.ordinal() < settled) {
            if chat.facts.insert(fact.ordinal(), fact.clone()).is_none() {
                kept.held += 1;
            }
        }
        while kept.held > AT_MOST && kept.chats.len() > 1 {
            let oldest = kept
                .chats
                .iter()
                .filter(|(name, _)| name.as_str() != reference)
                .min_by_key(|(_, chat)| chat.asked)
                .map(|(name, _)| name.clone());
            let Some(oldest) = oldest else { break };
            kept.forget(&oldest);
        }
        // One chat alone is over the limit: it starts again with what was asked last.
        if kept.held > AT_MOST {
            kept.forget(reference);
        }
    }

    /// Drop what is kept of a chat that was deleted.
    pub(in crate::runner) fn drop_chat(&self, reference: &str) {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        kept.forget(reference);
    }
}

impl Chats {
    fn forget(&mut self, reference: &str) {
        if let Some(chat) = self.chats.remove(reference) {
            self.held -= chat.facts.len();
        }
    }
}
