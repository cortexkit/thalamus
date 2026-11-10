//! The notices a session owes its compaction provider (contract W5.2 and N1-N3).
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! After every durable change to the transcript the runner tells the provider where it
//! stands, with the entries written since its last notice in compact form. Only one
//! notice is in flight at a time: changes made while one is unanswered go into the next
//! (N3). A notice is a convenience, not the source of truth, so one that fails only
//! delays the provider until the next; its events are kept for that one.

use cortexkit_role_compaction::notice::{
    Conditions, Event, NoticeAnswer, NoticeRequest, ENTRIES_BUDGET_BYTES,
};
use cortexkit_role_compaction::read::{Cursor, Entry};
use cortexkit_role_compaction::view::AppliedView;
use serde::{Deserialize, Serialize};

use super::counts::{carries_counts, strip_counts, Counting};

/// A session's notice state, kept with the session so a restart neither repeats a
/// sequence number nor loses a change.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Outbox {
    /// The last notice's `seq`; 0 before the first.
    pub seq: u64,
    /// A notice was sent and has no answer yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_flight: bool,
    /// Something changed that no notice has carried yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dirty: bool,
    /// The newest entry the provider was last told about: set when it answers a notice
    /// `received`, never when the notice is only sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_newest: Option<Cursor>,
    /// The newest entry the notice in flight carries, which becomes `sent_newest` once
    /// the provider answers it `received`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sending_newest: Option<Cursor>,
    /// The `changed_from` the notice in flight reports, restored if it isn't received.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sending_changed_from: Option<u64>,
    /// The lowest ordinal a revert, branch switch or host edit changed since the last
    /// notice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_from: Option<u64>,
    /// Events not carried by a notice yet, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Event>,
    /// The events of the notice in flight, kept until it is answered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sending: Vec<Event>,
}

/// What the runner does after an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum After {
    /// Nothing; send the next notice when something changes.
    Idle,
    /// Changes arrived while the notice was in flight: send the next one now.
    SendNext,
    /// The provider doesn't know the session (it restarted): call Setup first.
    Setup,
}

impl Outbox {
    /// Entries were written or the newest one changed.
    pub fn wrote(&mut self) {
        self.dirty = true;
    }

    /// Entries from `ordinal` on may differ from what the provider was sent.
    pub fn changed_from(&mut self, ordinal: u64) {
        self.changed_from = Some(self.changed_from.map_or(ordinal, |from| from.min(ordinal)));
        self.dirty = true;
    }

    pub fn event(&mut self, event: Event) {
        self.events.push(event);
        self.dirty = true;
    }

    /// The notice to send now, or `None` while one is in flight or when nothing changed.
    /// `entries` are the session's numbered entries on the active path; a transcript a
    /// revert emptied still gets its notice, with no `newest`. With `counting`, the
    /// carried entries get their token counts, and a notice carrying any count, its
    /// conditions' `system_tokens` and `tools_tokens` included, names their family.
    /// `speaks_for` is whether the provider declared entry attribution at its last Setup:
    /// without it the carried entries leave out whose words they carry
    /// ([`super::speaks_for_as_declared`]), before the budget below weighs them.
    pub fn next(
        &mut self,
        entries: &[Entry],
        applied_view: Option<AppliedView>,
        conditions: Conditions,
        counting: Option<&Counting<'_>>,
        speaks_for: bool,
    ) -> Option<NoticeRequest> {
        if self.in_flight || !self.dirty {
            return None;
        }
        // Entries after the newest one the provider saw, that one again if it changed
        // since (a tool got its result), and everything a revert or edit changed.
        let sent = self.sent_newest.as_ref();
        let resend_from = match (self.changed_from, sent) {
            (Some(from), _) => from,
            (None, Some(sent)) => {
                let same = entries
                    .iter()
                    .any(|entry| entry.ordinal == sent.ordinal && entry.digest == sent.digest);
                if same {
                    sent.ordinal + 1
                } else {
                    sent.ordinal
                }
            }
            (None, None) => 0,
        };
        let mut carried: Vec<Entry> = entries
            .iter()
            .filter(|entry| entry.ordinal >= resend_from)
            .map(|entry| {
                let mut compact = super::compact(entry);
                super::speaks_for_as_declared(&mut compact, speaks_for);
                if let Some(counting) = counting {
                    counting.add(entry, &mut compact);
                }
                compact
            })
            .collect();
        // Over the budget, the entries' counts go first, then the entries themselves; the
        // provider reads what it misses with `session.entries` (W4.11 "Notice budget").
        if over_budget(&carried) && carried.iter().any(carries_counts) {
            carried.iter_mut().for_each(strip_counts);
        }
        if over_budget(&carried) {
            carried.clear();
        }
        let counted = carried.iter().any(carries_counts)
            || conditions.system_tokens.is_some()
            || conditions.tools_tokens.is_some()
            || conditions.notes_tokens.is_some();
        let mut events = Vec::new();
        self.sending_changed_from = self.changed_from.take();
        if let Some(from) = self.sending_changed_from {
            events.push(Event::TranscriptChanged { from_ordinal: from });
        }
        // `sending` keeps only the queued events: a lost notice's reported change comes
        // back through `changed_from`, so it isn't reported twice.
        self.sending = std::mem::take(&mut self.events);
        events.extend(self.sending.iter().cloned());
        self.seq += 1;
        self.in_flight = true;
        self.dirty = false;
        let newest = entries
            .last()
            .map(|entry| Cursor::new(entry.ordinal, entry.mid.clone(), entry.digest.clone()));
        self.sending_newest = newest.clone();
        let mut notice = NoticeRequest::new(self.seq, conditions)
            .with_events(events)
            .with_entries(carried);
        if let Some(newest) = newest {
            notice = notice.with_newest(newest);
        }
        if let Some(view) = applied_view {
            notice = notice.with_applied_view(view);
        }
        // A reader drops counts that come without their family.
        if let (true, Some(counting)) = (counted, counting) {
            notice = notice
                .with_token_family(counting.family().label.clone())
                .with_token_family_exact(counting.family().exact);
        }
        Some(notice)
    }

    /// The in-flight notice was answered, or its call failed (`None`).
    pub fn answered(&mut self, answer: Option<NoticeAnswer>) -> After {
        self.in_flight = false;
        let sending = std::mem::take(&mut self.sending);
        let sending_newest = self.sending_newest.take();
        let sending_changed_from = self.sending_changed_from.take();
        match answer {
            Some(NoticeAnswer::Received) => self.sent_newest = sending_newest,
            // A provider that lost the session, a call that failed, or an answer this
            // runner doesn't know: the provider may not have seen this notice, so its
            // events, its entries and its reported change all go with the next one.
            _ => {
                let later = std::mem::replace(&mut self.events, sending);
                self.events.extend(later);
                if let Some(from) = sending_changed_from {
                    self.changed_from = Some(self.changed_from.map_or(from, |at| at.min(from)));
                }
                self.dirty = true;
            }
        }
        match answer {
            Some(NoticeAnswer::SetupRequired) => After::Setup,
            Some(NoticeAnswer::Received) if self.dirty => After::SendNext,
            // A failed call isn't retried at once, so a provider that is down is not
            // called in a loop: what it missed goes with the next change's notice.
            _ => After::Idle,
        }
    }
}

/// Whether `entries`, a notice's compact entries, are over the notice's budget.
fn over_budget(entries: &[Entry]) -> bool {
    serde_json::to_vec(entries).map_or(usize::MAX, |bytes| bytes.len()) > ENTRIES_BUDGET_BYTES
}

#[cfg(test)]
mod tests;
