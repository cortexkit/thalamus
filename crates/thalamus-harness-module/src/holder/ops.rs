//! The holder's op records: one per mutation it sent, or may have sent, to its host.
//!
//! A record exists so that an op id sent twice is answered from it and never sent to the
//! host again. Which ids can come back decides how long a record is kept:
//! - An op marked `once` is one whose sender never sends its id again (a fresh random id
//!   per request, or a counter under the attachment's generation). Its record lives only
//!   while it can matter: accepted, pending, or `unknown`. Once it is done, its answer goes
//!   to its one caller and the record is dropped. An `unknown` one stays, blocking its
//!   conflict key and listed to the next instance, until it is resolved; then it is dropped.
//! - An op not marked is keyed: its id comes from an intent the module stored and may send
//!   again, from a later instance too, until its store settles it. Its record is kept, its
//!   answer with it, for the holder's life. Few ops are of this kind, and their count is in
//!   the holder's `describe` answer so growth is visible. Unmarked is the safe side: a
//!   sender that forgets the mark costs memory, never a second send.
//!
//! Admission checks for an `unknown` op on the new op's conflict key through an index of
//! the `unknown` ops by key, so a new op's cost doesn't grow with the ops before it.

use super::protocol::{code, OpRecord, OpState};
use std::collections::{BTreeMap, BTreeSet};

/// Why a mutation was refused before it reached the host.
#[derive(Debug)]
pub(super) struct OpRefusal {
    pub code: &'static str,
    pub message: String,
    /// For a refusal behind an `unknown` op: that op's id and subject, so the instance can
    /// read from the host what it did and resolve it.
    pub blocking: Option<(String, Option<String>)>,
}

/// The records and the index of `unknown` ops by conflict key.
#[derive(Default)]
pub(super) struct OpTable {
    records: BTreeMap<String, OpRecord>,
    /// Per conflict key, the ids of its `unknown` ops.
    unknown: BTreeMap<String, BTreeSet<String>>,
}

/// A new op, as [`OpTable::admit`] takes it.
pub(super) struct NewOp {
    pub op_id: String,
    pub fingerprint: String,
    pub conflict: Option<String>,
    pub once: bool,
    pub subject: Option<String>,
}

impl OpTable {
    /// Take `op` for a mutation: `Ok(true)` when it is new and the caller must send it,
    /// `Ok(false)` when its id is held and it is answered from its record. Refused when
    /// the id is held for something else, or an op naming the same conflict key is
    /// `unknown`; that refusal names the blocking op.
    pub(super) fn admit(&mut self, op: NewOp) -> Result<bool, OpRefusal> {
        if let Some(known) = self.records.get(&op.op_id) {
            if known.fingerprint != op.fingerprint {
                return Err(OpRefusal {
                    code: code::OP_CONFLICT,
                    message: format!("op {} was taken for something else", op.op_id),
                    blocking: None,
                });
            }
            return Ok(false);
        }
        let blocking = op
            .conflict
            .as_ref()
            .and_then(|key| self.unknown.get(key))
            .and_then(|ids| ids.first())
            .and_then(|id| self.records.get(id));
        if let Some(blocking) = blocking {
            return Err(OpRefusal {
                code: code::BLOCKED_BY_UNKNOWN,
                message: format!(
                    "op {} on the same work is unknown; resolve it first",
                    blocking.op_id
                ),
                blocking: Some((blocking.op_id.clone(), blocking.subject.clone())),
            });
        }
        self.records.insert(
            op.op_id.clone(),
            OpRecord {
                op_id: op.op_id,
                fingerprint: op.fingerprint,
                conflict: op.conflict,
                state: OpState::Accepted,
                result: None,
                once: op.once,
                subject: op.subject,
            },
        );
        Ok(true)
    }

    /// Op `op_id` moves to `state`, with `result` when one is given: the record as it now
    /// stands, for the op's caller. A `once` op that is done is dropped here, so the
    /// returned record is the only place its answer remains. `None` for an op not held.
    pub(super) fn set(
        &mut self,
        op_id: &str,
        state: OpState,
        result: Option<serde_json::Value>,
    ) -> Option<OpRecord> {
        let op = self.records.get_mut(op_id)?;
        let was_unknown = op.state == OpState::Unknown;
        op.state = state;
        if result.is_some() {
            op.result = result;
        }
        let answer = op.clone();
        if let Some(key) = &answer.conflict {
            match (was_unknown, state == OpState::Unknown) {
                (false, true) => {
                    self.unknown
                        .entry(key.clone())
                        .or_default()
                        .insert(op_id.to_owned());
                }
                (true, false) => {
                    if let Some(ids) = self.unknown.get_mut(key) {
                        ids.remove(op_id);
                        if ids.is_empty() {
                            self.unknown.remove(key);
                        }
                    }
                }
                _ => {}
            }
        }
        if answer.once && state == OpState::Done {
            self.records.remove(op_id);
        }
        Some(answer)
    }

    /// The instance confirmed from the host what `unknown` op `op_id` did: it is done with
    /// `outcome`, and work behind it may run. An op already done is answered as it is.
    pub(super) fn resolve(
        &mut self,
        op_id: &str,
        outcome: serde_json::Value,
    ) -> Result<OpRecord, (&'static str, String)> {
        let op = self
            .records
            .get(op_id)
            .ok_or_else(|| (code::NO_SUCH_OP, format!("no op {op_id}")))?;
        if op.state != OpState::Unknown {
            return Ok(op.clone());
        }
        self.set(op_id, OpState::Done, Some(outcome))
            .ok_or_else(|| (code::NO_SUCH_OP, format!("no op {op_id}")))
    }

    pub(super) fn get(&self, op_id: &str) -> Option<&OpRecord> {
        self.records.get(op_id)
    }

    /// The ops not yet done, which pass to a newly attached instance.
    pub(super) fn open(&self) -> Vec<OpRecord> {
        self.records
            .values()
            .filter(|op| op.state != OpState::Done)
            .cloned()
            .collect()
    }

    /// How many records the holder holds, of either kind.
    pub(super) fn len(&self) -> usize {
        self.records.len()
    }

    /// How many keyed records the holder keeps for its life.
    pub(super) fn kept(&self) -> usize {
        self.records.values().filter(|op| !op.once).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new(op_id: &str, conflict: &str, once: bool) -> NewOp {
        NewOp {
            op_id: op_id.into(),
            fingerprint: format!("f:{op_id}"),
            conflict: Some(conflict.into()),
            once,
            subject: Some(format!("subject:{op_id}")),
        }
    }

    fn run(table: &mut OpTable, op: NewOp, end: OpState) -> OpRecord {
        let op_id = op.op_id.clone();
        assert!(table
            .admit(op)
            .unwrap_or_else(|refusal| panic!("{}", refusal.message)));
        table.set(&op_id, OpState::Pending, None).unwrap();
        table
            .set(&op_id, end, Some(serde_json::json!({"written": true})))
            .unwrap()
    }

    /// Ten thousand `once` ops on one conflict key leave no record, and each caller still
    /// gets its answer.
    #[test]
    fn once_ops_leave_no_record_when_done() {
        let mut table = OpTable::default();
        for n in 0..10_000 {
            let answer = run(
                &mut table,
                new(&format!("once-{n}"), "stdin", true),
                OpState::Done,
            );
            assert_eq!((answer.state, answer.once), (OpState::Done, true));
        }
        assert_eq!((table.len(), table.kept()), (0, 0));
        assert!(table.unknown.is_empty());
    }

    /// A `once` op that ends `unknown` blocks its conflict key, is listed to a new
    /// attachment, and is dropped when resolved; other keys are never blocked.
    #[test]
    fn an_unknown_once_op_blocks_its_key_until_resolved_and_is_then_dropped() {
        let mut table = OpTable::default();
        run(&mut table, new("lost", "stdin", true), OpState::Unknown);
        let refused = table.admit(new("after", "stdin", true)).err().unwrap();
        assert_eq!(refused.code, code::BLOCKED_BY_UNKNOWN);
        assert_eq!(
            refused.blocking,
            Some(("lost".to_owned(), Some("subject:lost".to_owned())))
        );
        assert!(table.admit(new("elsewhere", "session-2", true)).unwrap());
        let open: Vec<_> = table.open().into_iter().map(|op| op.op_id).collect();
        assert_eq!(open, ["elsewhere", "lost"]);
        let resolved = table
            .resolve("lost", serde_json::json!({"seen": true}))
            .unwrap();
        assert_eq!(resolved.state, OpState::Done);
        assert!(table.get("lost").is_none(), "a resolved once op was kept");
        assert!(table.unknown.is_empty());
        assert!(table.admit(new("after", "stdin", true)).unwrap());
    }

    /// An op not marked `once` is keyed: its record stays when done, answers its id again
    /// without a second send, and counts as kept.
    #[test]
    fn keyed_ops_are_kept_and_answer_their_id_again() {
        let mut table = OpTable::default();
        run(&mut table, new("stop-1", "stdin", false), OpState::Done);
        assert_eq!((table.len(), table.kept()), (1, 1));
        assert!(!table.admit(new("stop-1", "stdin", false)).unwrap());
        let mut other = new("stop-1", "stdin", false);
        other.fingerprint = "something else".into();
        assert_eq!(table.admit(other).err().unwrap().code, code::OP_CONFLICT);
        // A keyed op resolved from unknown is kept too.
        run(&mut table, new("stop-2", "stdin", false), OpState::Unknown);
        table.resolve("stop-2", serde_json::json!({})).unwrap();
        assert_eq!(table.get("stop-2").unwrap().state, OpState::Done);
        assert_eq!(table.kept(), 2);
    }
}
