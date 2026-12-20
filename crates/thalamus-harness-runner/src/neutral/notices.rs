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
use cortexkit_role_compaction::part::{PartBody, ToolStatus};
use cortexkit_role_compaction::read::{Cursor, Entry};
use cortexkit_role_compaction::view::{AppliedView, ViewRefusal};
use serde::{Deserialize, Serialize};

use super::counts::{carries_counts, strip_counts, Counting};

/// A session's notice state, kept with the session so a restart does not lose a pending notice.
/// The next successful Setup restarts the notice sequence.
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
    /// Conditions and applied view the provider last received. Old stored outboxes
    /// have no snapshot, so their next notice is sent conservatively.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sent_context: Option<NoticeContext>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sending_context: Option<NoticeContext>,
    /// The entries the provider last received with a tool call that could still change
    /// (one not yet completed, failed or denied), each as it was sent, oldest first, at
    /// most [`RUNNING_KEPT`]. Such an entry changes when its call finishes, which can
    /// happen after newer entries were sent; the next notice resends from the oldest one
    /// whose digest no longer matches, so the provider doesn't keep a finished call as
    /// running.
    ///
    /// It is stored with the rest of the outbox only because the outbox is loaded again
    /// for every notice attempt, so the set must outlive one attempt within a run.
    /// Losing it is harmless: a build without these fields, rolled back to or forward
    /// from, drops them when it rewrites the outbox, but that is a restart, a restart
    /// sets the session up with its provider again, and Setup fills the set again from
    /// the entries it names ([`Named`]). Empty, it isn't written, so an outbox with no
    /// running call stores exactly what it did before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sent_running: Vec<Cursor>,
    /// The running entries the provider holds once it has the notice in flight: they
    /// become [`Self::sent_running`] when the provider answers that notice `received`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sending_running: Vec<Cursor>,
    /// The notice in flight was built before the session's latest Setup, so its answer
    /// says nothing about what the provider holds since ([`Self::set_up`]). A build
    /// without this field drops it; that is a restart, and a restart sets the session up
    /// again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    superseded: bool,
    /// The next notice goes even when nothing changed since the provider last received
    /// one: set for a single notice by the session's notice pass when the runner refused
    /// one of the provider's reads, as one to ask again, and can now answer it
    /// (`crate::neutral::session::Compaction::wake`). Never stored.
    #[serde(skip)]
    pub(crate) wake: bool,
}

/// What a Setup tells the provider it holds, taken from the session's entries when the
/// Setup is built: the newest entry, which Setup names, and the entries with a tool call
/// that could still change. The provider reads its entries again when it is set up, so
/// it holds each of them at least as new as this.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Named {
    newest: Option<Cursor>,
    running: Vec<Cursor>,
}

impl Named {
    /// `entries` are the session's numbered entries on the active path, oldest first.
    /// Reading them all is this Setup's own cost, paid once per Setup; the provider
    /// reads the same entries to answer it.
    pub fn of(entries: &[Entry]) -> Self {
        let cursor =
            |entry: &Entry| Cursor::new(entry.ordinal, entry.mid.clone(), entry.digest.clone());
        Self {
            newest: entries.last().map(cursor),
            running: entries
                .iter()
                .filter(|entry| may_change(entry))
                .take(RUNNING_KEPT)
                .map(cursor)
                .collect(),
        }
    }

    /// The entry Setup names as the session's newest; `None` for an empty transcript.
    pub fn newest(&self) -> Option<&Cursor> {
        self.newest.as_ref()
    }
}

/// The most entries with a call that could still change the outbox keeps
/// ([`Outbox::sent_running`]): the oldest ones. A session rarely holds more than a few.
/// A change to one past the bound reaches the provider when it next reads its entries
/// again: at its next Setup, or when that entry is the newest it was sent.
pub const RUNNING_KEPT: usize = 64;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct NoticeContext {
    conditions: Conditions,
    applied_view: Option<AppliedView>,
    /// The count family matters here only for condition counts. Entry counts alone
    /// do not trigger notices, and a caught-up notice carries no entries.
    condition_family: Option<(String, bool)>,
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
    /// Does a sent or in-flight notice still track the digest of this message?
    pub(crate) fn tracks_entry(&self, mid: &str) -> bool {
        self.sent_newest
            .iter()
            .chain(&self.sending_newest)
            .chain(&self.sent_running)
            .chain(&self.sending_running)
            .any(|cursor| cursor.mid == mid)
    }

    /// A Setup was answered `ready`. The provider reads the session's entries again, up
    /// to the one Setup named, so the next notice carries only what is newer than that
    /// entry or changed since Setup was built, not the window again (contract N6): a
    /// result that reaches the named entry's tool call later changes its digest and so
    /// sends it again, as does a change to an older entry whose call was still running
    /// (`named`). The notice itself always goes, with the runner's conditions, since the
    /// provider holds none from this Setup.
    pub(super) fn set_up(&mut self, named: Named) {
        self.seq = 0;
        self.sent_newest = named.newest;
        self.sent_context = None;
        self.sent_running = named.running;
        // A revert or edit the provider wasn't told of yet is still reported, but its
        // entries aren't sent again: they are among those the provider reads now.
        if let Some(from) = self.changed_from.take() {
            self.report_change(from);
        }
        // An older in-flight notice cannot acknowledge the newly set-up state.
        self.superseded = self.in_flight;
        self.sending_newest = None;
        self.sending_context = None;
        self.sending_running.clear();
        self.wrote();
    }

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

    /// Leave out of the notices still to be sent every `view_refused` whose refusal is
    /// `render_failed`: the provider's latest Setup didn't declare
    /// `compaction-render-failed/v1` (compaction contract W1.4), so it is never told.
    /// The rendering fallback the report was about applies all the same.
    pub fn withhold_render_failed(&mut self) {
        self.events.retain(|event| {
            !matches!(
                event,
                Event::ViewRefused {
                    refusal: ViewRefusal::RenderFailed { .. },
                    ..
                }
            )
        });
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
        let newest = entries
            .last()
            .map(|entry| Cursor::new(entry.ordinal, entry.mid.clone(), entry.digest.clone()));
        let condition_counts = conditions.system_tokens.is_some()
            || conditions.tools_tokens.is_some()
            || conditions.notes_tokens.is_some();
        let context = NoticeContext {
            conditions: conditions.clone(),
            applied_view: applied_view.clone(),
            condition_family: counting.filter(|_| condition_counts).map(|counting| {
                let family = counting.family();
                (family.label.clone(), family.exact)
            }),
        };
        // Entries after the newest one the provider saw, that one again if it changed
        // since (a tool got its result), and everything a revert or edit changed.
        let sent = self.sent_newest.as_ref();
        let resend_from = match (self.changed_from, sent) {
            (Some(from), _) => from,
            (None, Some(sent)) => {
                let same = at(entries, sent).is_some_and(|entry| entry.digest == sent.digest);
                if same {
                    sent.ordinal + 1
                } else {
                    sent.ordinal
                }
            }
            (None, None) => 0,
        };
        // An older entry sent with a call that could still change, which changed since:
        // its call finished, or its host closed it without a result.
        let changed_running = self
            .sent_running
            .iter()
            .filter(|sent| at(entries, sent).is_some_and(|entry| entry.digest != sent.digest))
            .map(|sent| sent.ordinal)
            .min();
        let resend_from = changed_running.map_or(resend_from, |from| from.min(resend_from));
        let first = entries.partition_point(|entry| {
            #[cfg(any(test, feature = "test-seams"))]
            tests::inspected(1);
            entry.ordinal < resend_from
        });
        let resent = &entries[first..];
        // A write signal can race a notice or repeat a host batch. Once the provider
        // received this state, another signal alone is not a transcript change.
        // Explicit edits and events still go out, even if the newest cursor is stable,
        // and so does a wake, which then carries no entry and no event.
        if !self.wake
            && self.changed_from.is_none()
            && self.events.is_empty()
            && newest == self.sent_newest
            && self.sent_context.as_ref() == Some(&context)
            && resent.is_empty()
        {
            self.dirty = false;
            return None;
        }
        self.wake = false;
        let carried = carry(resent, counting, speaks_for);
        let counted = carried.iter().any(carries_counts) || condition_counts;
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
        self.sending_newest = newest.clone();
        self.sending_context = Some(context);
        self.sending_running = self.running_after(entries, resend_from, resent);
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
        let sending_context = self.sending_context.take();
        let sending_running = std::mem::take(&mut self.sending_running);
        let superseded = std::mem::take(&mut self.superseded);
        match answer {
            // The provider took this notice before the Setup that followed it. Its
            // events reached the provider; what the provider holds of the entries is
            // what that Setup named, already recorded.
            Some(NoticeAnswer::Received) if superseded => {}
            Some(NoticeAnswer::Received) => {
                self.sent_newest = sending_newest;
                self.sent_context = sending_context;
                self.sent_running = sending_running;
            }
            // A provider that lost the session, a call that failed, or an answer this
            // runner doesn't know: the provider may not have seen this notice, so its
            // events, its entries and its reported change all go with the next one.
            _ => {
                let later = std::mem::replace(&mut self.events, sending);
                self.events.extend(later);
                match sending_changed_from {
                    // As a Setup treats a change not yet reported ([`Self::set_up`]).
                    Some(from) if superseded => self.report_change(from),
                    Some(from) => {
                        self.changed_from = Some(self.changed_from.map_or(from, |at| at.min(from)));
                    }
                    None => {}
                }
                self.dirty = true;
            }
        }
        match answer {
            // A notice built before the latest Setup asks for a Setup the session has
            // had since. The notice that Setup left owed goes next; if the provider
            // lost the session again, that one says so.
            Some(NoticeAnswer::SetupRequired) if superseded => After::SendNext,
            Some(NoticeAnswer::SetupRequired) => After::Setup,
            Some(NoticeAnswer::Received) if self.dirty => After::SendNext,
            // A failed call isn't retried at once, so a provider that is down is not
            // called in a loop: what it missed goes with the next change's notice.
            _ => After::Idle,
        }
    }
}

impl Outbox {
    /// Queue the report that entries from `ordinal` on differ from what the provider was
    /// sent, ahead of the other queued events, where a notice puts it, without marking
    /// those entries to be sent again.
    fn report_change(&mut self, ordinal: u64) {
        self.events.insert(
            0,
            Event::TranscriptChanged {
                from_ordinal: ordinal,
            },
        );
    }

    /// The entries with a call that could still change that the provider holds once a
    /// notice resending `entries` from ordinal `resend_from` on is received: those it held
    /// before that ordinal, still as it was sent them, and those the notice carries (or,
    /// past its budget, leaves the provider to read). Oldest first, at most
    /// [`RUNNING_KEPT`]. Its cost follows the kept set and the entries resent, never the
    /// entries before `resend_from`.
    fn running_after(&self, entries: &[Entry], resend_from: u64, resent: &[Entry]) -> Vec<Cursor> {
        let held = self.sent_running.iter().filter(|sent| {
            sent.ordinal < resend_from
                && at(entries, sent).is_some_and(|entry| entry.digest == sent.digest)
        });
        let resent = resent
            .iter()
            .filter(|entry| {
                #[cfg(any(test, feature = "test-seams"))]
                tests::inspected(1);
                may_change(entry)
            })
            .map(|entry| Cursor::new(entry.ordinal, entry.mid.clone(), entry.digest.clone()));
        held.cloned().chain(resent).take(RUNNING_KEPT).collect()
    }
}

/// The entry of `entries`, ordered by ordinal, that `sent` names: the same ordinal and
/// message. `None` when the entries no longer hold it there.
fn at<'a>(entries: &'a [Entry], sent: &Cursor) -> Option<&'a Entry> {
    let index = entries
        .binary_search_by_key(&sent.ordinal, |entry| {
            #[cfg(any(test, feature = "test-seams"))]
            tests::inspected(1);
            entry.ordinal
        })
        .ok()?;
    Some(&entries[index]).filter(|entry| entry.mid == sent.mid)
}

/// Whether `entry` holds a tool call that could still change: one not yet completed,
/// failed or denied, which a view may not cut either.
fn may_change(entry: &Entry) -> bool {
    entry
        .parts
        .iter()
        .filter(|part| !part.omitted)
        .any(|part| match &part.body {
            PartBody::Tool(tool) => !matches!(
                tool.status,
                ToolStatus::Completed | ToolStatus::Error | ToolStatus::Denied
            ),
            _ => false,
        })
}

/// When even the bare suffix can't fit, the provider reads it itself. Don't map or
/// token-count the rest of that suffix, or allocate its serialized bytes, to decide this.
fn carry(entries: &[Entry], counting: Option<&Counting<'_>>, speaks_for: bool) -> Vec<Entry> {
    let mut carried = Vec::new();
    let mut budget = Budget(ENTRIES_BUDGET_BYTES - 2); // The JSON array's brackets.
    for entry in entries {
        #[cfg(any(test, feature = "test-seams"))]
        tests::inspected(1);
        let mut compact = super::compact(entry);
        super::speaks_for_as_declared(&mut compact, speaks_for);
        if !budget.fits(&compact, !carried.is_empty()) {
            return Vec::new();
        }
        carried.push(compact);
    }
    if let Some(counting) = counting {
        let mut budget = Budget(ENTRIES_BUDGET_BYTES - 2);
        for (index, (entry, compact)) in entries.iter().zip(&mut carried).enumerate() {
            counting.add(entry, compact);
            if !budget.fits(compact, index != 0) {
                // Send the full suffix without counts rather than only part of it.
                carried[..=index].iter_mut().for_each(strip_counts);
                break;
            }
        }
    }
    carried
}

struct Budget(usize);

impl Budget {
    fn fits(&mut self, entry: &Entry, comma: bool) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        tests::serialized(1);
        if comma {
            let Some(left) = self.0.checked_sub(1) else {
                return false;
            };
            self.0 = left;
        }
        serde_json::to_writer(self, entry).is_ok()
    }
}

impl std::io::Write for Budget {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or_else(|| std::io::Error::other("notice entries exceeded budget"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(any(test, feature = "test-seams"))]
mod tests;
