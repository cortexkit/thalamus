use super::super::{store, RunRecord, Runner, SendRecord};
use crate::bridge::shim_v4::Message;
use std::collections::BTreeMap;
use thalamus_harness::contract::DeliveryClass;
use thalamus_harness::ledger::ReceiptState;

/// A contiguous window of OpenCode's native history, not the runner's storage order.
pub struct OpencodeOrder {
    /// Oldest first, including entries the runner may have stored already.
    pub mids: Vec<String>,
    /// For a steer, the preceding model message, if no idle row separates them.
    pub steer_after: BTreeMap<String, String>,
}

impl OpencodeOrder {
    /// The native page can end inside a long turn. Join its leading edge
    /// to the current lineage by a shared message, not by comparing a page
    /// offset with a stored ordinal. The host can include a turn boundary
    /// that has no message in the runner's index.
    fn proves_across_page(
        &self,
        original: &str,
        successor: &str,
        preceding: &str,
        steer: &str,
        ordinal: impl Fn(&str) -> rusqlite::Result<Option<u64>>,
    ) -> rusqlite::Result<bool> {
        if self.proves_late(original, successor, preceding, steer) {
            return Ok(true);
        }
        let position = |mid| self.mids.iter().position(|id| id == mid);
        let (Some(before), Some(late)) = (position(preceding), position(steer)) else {
            return Ok(false);
        };
        if before >= late || position(original).is_some() {
            return Ok(false);
        }
        let Some(old) = ordinal(original)? else {
            return Ok(false);
        };
        let next = position(successor);
        let through = next.unwrap_or(before);
        if through > before {
            return Ok(false);
        }
        for mid in &self.mids[..=through] {
            if let Some(anchor) = ordinal(mid)? {
                return Ok(if next.is_some() {
                    old < anchor
                } else {
                    ordinal(successor)?.is_some_and(|start| old < start && start < anchor)
                });
            }
        }
        Ok(false)
    }

    fn proves_late(&self, original: &str, successor: &str, preceding: &str, steer: &str) -> bool {
        let position = |mid| self.mids.iter().position(|id| id == mid);
        matches!(
            (position(original), position(successor), position(preceding), position(steer)),
            (Some(old), Some(next), Some(before), Some(late)) if old < next && next <= before && before < late
        )
    }
}

impl Runner {
    /// Attribute a newly stored steer from native evidence alone. The receipt and its
    /// run binding still tell where the steer was sent; the entry says where it landed.
    pub(super) fn opencode_steer_owner(
        &self,
        (reference, lineage): (&str, &str),
        order: &OpencodeOrder,
        message: &Message,
        original: &str,
        (batch, owners): (&[Message], &[Option<String>]),
        person_runs: &[(String, String)],
    ) -> Result<Option<String>, super::super::Error> {
        let Some(preceding) = order.steer_after.get(&message.mid) else {
            return Ok(None);
        };
        let delivery = &message.message["metadata"][store::entry_codec::opencode2::DELIVERY_KEY];
        let Some(delivery_id) = delivery["delivery_id"]
            .as_str()
            .filter(|id| id.ends_with(":join"))
        else {
            // A legacy steer can also be the send that starts a run.
            return Ok(None);
        };
        self.store.snapshot(reference, |tx| {
            let successor = match batch
                .iter()
                .zip(owners)
                .find(|(row, _)| &row.mid == preceding)
            {
                Some((_, owner)) => owner.clone(),
                None => tx
                    .entry_index_by_mid(lineage, preceding)?
                    .and_then(|entry| entry.run_id),
            };
            let Some(successor) = successor.filter(|run| run != original) else {
                return Ok(None);
            };
            let landed = tx.delivery_receipt(delivery_id)?.is_some_and(|receipt| {
                receipt.request.class == DeliveryClass::Steer
                    && matches!(receipt.state, ReceiptState::Landed { .. })
                    && receipt
                        .host_metadata
                        .is_some_and(|ids| ids.message_id.0 == message.mid)
            });
            if !landed {
                return Ok(None);
            }
            let endpoints = (
                starter(tx, lineage, original, &[])?,
                starter(tx, lineage, &successor, person_runs)?,
            );
            Ok(match endpoints {
                (Some(old), Some(next))
                    if order.proves_across_page(
                        &old,
                        &next,
                        preceding,
                        &message.mid,
                        |mid| tx.entry_ordinal(lineage, mid),
                    )? =>
                {
                    Some(successor)
                }
                _ => None,
            })
        })
    }
}

fn starter(
    tx: &store::Tx<'_>,
    lineage: &str,
    run_id: &str,
    person_runs: &[(String, String)],
) -> rusqlite::Result<Option<String>> {
    if let Some((_, mid)) = person_runs.iter().find(|(run, _)| run == run_id) {
        return Ok(Some(mid.clone()));
    }
    let Some(run) = tx
        .run_state::<RunRecord>(run_id)?
        .filter(|run| run.lineage == lineage)
    else {
        return Ok(None);
    };
    if let Some(start) = run.start_message {
        return Ok(Some(start));
    }
    // The starter and steer can be taken in by the same batch, before observation
    // moves a pending run to active. Its landed starter receipt names the same row.
    let Some(send) = tx
        .send::<SendRecord>(&run.send_id)?
        .filter(|send| send.run_id == run_id && send.lineage == lineage)
    else {
        return Ok(None);
    };
    Ok(tx
        .delivery_receipt(&send.delivery_id)?
        .filter(|receipt| matches!(receipt.state, ReceiptState::Landed { .. }))
        .and_then(|receipt| receipt.host_metadata)
        .map(|ids| ids.message_id.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(mids: &[&str]) -> OpencodeOrder {
        OpencodeOrder {
            mids: mids.iter().map(|mid| (*mid).to_owned()).collect(),
            steer_after: BTreeMap::new(),
        }
    }

    #[test]
    fn late_steer_requires_a_shared_anchor_on_the_same_history_line() {
        let lineage = |id: &str| {
            Ok(match id {
                "old" => Some(17),
                "next" => Some(42),
                "answer" => Some(43),
                "older" => Some(16),
                _ => None,
            })
        };
        let long = order(&["idle", "next", "answer", "late"]);
        assert!(long
            .proves_across_page("old", "next", "answer", "late", lineage)
            .unwrap());
        assert!(!long
            .proves_across_page("missing", "next", "answer", "late", lineage)
            .unwrap());
        assert!(!long
            .proves_across_page("answer", "next", "answer", "late", lineage)
            .unwrap());
        let both = order(&["answer", "late"]);
        assert!(both
            .proves_across_page("old", "next", "answer", "late", lineage)
            .unwrap());
        assert!(!both
            .proves_across_page("old", "older", "answer", "late", lineage)
            .unwrap());
        assert!(!both
            .proves_across_page("next", "old", "answer", "late", lineage)
            .unwrap());
        assert!(!order(&["fresh", "late"])
            .proves_across_page("old", "next", "fresh", "late", lineage)
            .unwrap());
    }

    #[test]
    fn opencode_steer_order_proves_late_after_the_successors_reply() {
        let window = order(&["old", "next", "next-reply", "steer"]);
        assert!(window.proves_late("old", "next", "next-reply", "steer"));
    }

    #[test]
    fn opencode_steer_order_does_not_move_a_steer_before_the_successor() {
        let window = order(&["old", "old-reply", "steer", "next"]);
        assert!(!window.proves_late("old", "next", "old-reply", "steer"));
    }

    #[test]
    fn opencode_steer_order_keeps_attribution_when_the_old_starter_is_outside_the_window() {
        let window = order(&["next", "next-reply", "steer"]);
        assert!(!window.proves_late("old", "next", "next-reply", "steer"));
    }
}
