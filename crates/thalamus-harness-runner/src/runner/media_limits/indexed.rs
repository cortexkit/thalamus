use std::collections::{HashMap, HashSet};

use serde_json::Value;

use super::{
    candidate, claude_media, is_finished_reply, native_calls, native_media, Ask, Candidate,
    Content, Inventory, Location, Refusal, Runner, SessionRecord,
};

const MAX_HISTORY_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct ReadBudget {
    remaining: usize,
    #[cfg(any(test, feature = "test-seams"))]
    largest_live_body: std::cell::Cell<usize>,
}

impl ReadBudget {
    pub(super) fn new(bytes: usize) -> Self {
        Self {
            remaining: bytes,
            #[cfg(any(test, feature = "test-seams"))]
            largest_live_body: std::cell::Cell::new(0),
        }
    }

    async fn row<'a>(
        &'a mut self,
        runner: &Runner,
        reference: &str,
        session: &SessionRecord,
        mid: String,
    ) -> Result<Option<MediaRow<'a>>, Refusal> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let Some(indexed_bytes) = runner
            .store
            .read(reference, |tx| tx.media_entry_size(&session.lineage, &mid))?
        else {
            return Ok(None);
        };
        if indexed_bytes > self.remaining {
            self.remaining = 0;
            return Ok(None);
        }
        let mut rows = runner
            .host_messages_if_present(reference, session, std::slice::from_ref(&mid))
            .await;
        let mut value = rows.remove(&mid);
        if session.harness == crate::runner::host::ANTIGRAVITY {
            runner
                .store
                .read(reference, |tx| tx.show_step_pictures(value.as_mut()))?;
        }
        let bytes = value.as_ref().map_or(indexed_bytes, |value| {
            indexed_bytes.max(crate::neutral::plan::encoded(value))
        });
        let fits = bytes <= self.remaining;
        self.remaining = self.remaining.saturating_sub(bytes);
        Ok(value.filter(|_| fits).map(|value| MediaRow {
            value,
            _budget: self,
            #[cfg(any(test, feature = "test-seams"))]
            bytes,
        }))
    }
}

/// A row borrows the budget exclusively, so it must be released before another
/// body is read. Candidates keep metadata, not payload bytes or JSON values.
struct MediaRow<'a> {
    value: Value,
    _budget: &'a mut ReadBudget,
    #[cfg(any(test, feature = "test-seams"))]
    bytes: usize,
}

impl MediaRow<'_> {
    fn resolve<'a>(
        &self,
        item: &'a Inventory,
        ordinal: u64,
        locate: impl FnOnce(&Value) -> Option<(&str, Option<Content>, String)>,
    ) -> Option<Candidate<'a>> {
        let found = locate(&self.value)?;
        #[cfg(any(test, feature = "test-seams"))]
        {
            // The stored row and one decoded attachment coexist while hashing.
            let decoded = found.1.as_ref().map_or(0, |content| content.size as usize);
            let peak = &self._budget.largest_live_body;
            peak.set(peak.get().max(self.bytes + decoded));
        }
        candidate(item, ordinal, found)
    }
}

fn tool_media<'a>(
    harness: &str,
    row: &'a Value,
    call: &str,
    at: usize,
) -> Option<(&'a str, Option<Content>, String)> {
    if harness == crate::runner::host::ANTIGRAVITY {
        let result = &row["parts"][0]["functionResponse"];
        if result["id"] != call {
            return None;
        }
        let picture = result["parts"].as_array()?.get(at)?;
        return super::step_media(&picture["inlineData"], call.to_owned());
    }
    let message = &row["message"];
    if harness == crate::runner::host::PI {
        if message["role"] != "toolResult" || message["toolCallId"] != call {
            return None;
        }
        let block = message["content"].as_array()?.get(at)?;
        if block["type"] != "image" {
            return None;
        }
        let bytes = crate::neutral::media::decode(block["data"].as_str()?)?;
        return Some((
            block["mimeType"].as_str()?,
            Some(Content::of(&bytes)),
            call.to_owned(),
        ));
    }
    let result = message["content"]
        .as_array()?
        .iter()
        .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == call)?;
    claude_media(result["content"].as_array()?.get(at)?, call.to_owned())
}

impl Runner {
    pub(super) async fn indexed_media_candidates<'a>(
        &self,
        reference: &str,
        session: &SessionRecord,
        ask: &'a Ask,
    ) -> Result<Vec<Candidate<'a>>, Refusal> {
        self.collect_media_candidates(
            reference,
            session,
            ask,
            &mut ReadBudget::new(MAX_HISTORY_BYTES),
        )
        .await
    }

    pub(super) async fn collect_media_candidates<'a>(
        &self,
        reference: &str,
        session: &SessionRecord,
        ask: &'a Ask,
        budget: &mut ReadBudget,
    ) -> Result<Vec<Candidate<'a>>, Refusal> {
        let mut by_mid = HashMap::<_, Vec<_>>::new();
        for (index, item) in ask.inventory.iter().enumerate() {
            by_mid
                .entry(item.mid.as_str())
                .or_default()
                .push((index, item));
        }
        let mut indexed = self.store.read(reference, |tx| {
            tx.entry_indexes_by_mid(
                &session.lineage,
                &by_mid.keys().copied().collect::<Vec<_>>(),
            )
        })?;
        indexed.sort_unstable_by_key(|entry| entry.ordinal);
        let mut found = Vec::new();
        let mut checked_replies = HashMap::new();
        for entry in indexed.into_iter().filter(|entry| entry.origin == "host") {
            if budget.remaining == 0 {
                break;
            }
            let items = &by_mid[entry.mid.as_str()];
            let Some(row) = budget.row(self, reference, session, entry.mid).await? else {
                continue;
            };
            checked_replies.insert(
                entry.ordinal,
                is_finished_reply(&session.harness, &row.value),
            );
            let mut wants = Vec::new();
            let external_tools = session.harness != crate::runner::host::OPENCODE2;
            let calls = external_tools
                .then(|| native_calls(&session.harness, &row.value).collect::<HashSet<_>>());
            for &(index, item) in items {
                if external_tools {
                    if let Some(Location::Call(call, at)) = Location::parse(&item.part) {
                        if calls.as_ref().is_some_and(|calls| calls.contains(call)) {
                            wants.push((index, item, call, at));
                        }
                        continue;
                    }
                }
                if let Some(image) = row.resolve(item, entry.ordinal, |row| {
                    native_media(&session.harness, row, &item.part)
                }) {
                    found.push((index, image));
                }
            }
            if wants.is_empty() {
                continue;
            }
            let pi = session.harness == crate::runner::host::PI;
            // Pi and Antigravity's agent store each result as a message of its own.
            let apart = pi || session.harness == crate::runner::host::ANTIGRAVITY;
            let count = if apart {
                calls.as_ref().map_or(0, HashSet::len)
            } else {
                1
            };
            drop(calls);
            drop(row);
            let result_mids = self.store.read(reference, |tx| {
                tx.media_result_mids(&session.lineage, entry.ordinal, count)
            })?;
            for mid in result_mids {
                let Some(row) = budget.row(self, reference, session, mid).await? else {
                    break;
                };
                if pi
                    && !matches!(
                        row.value["message"]["role"].as_str(),
                        Some("toolResult" | "system")
                    )
                {
                    break;
                }
                if apart && !pi && row.value["kind"] == "model" {
                    break;
                }
                wants.retain(|&(index, item, call, at)| {
                    if let Some(image) = row.resolve(item, entry.ordinal, |row| {
                        tool_media(&session.harness, row, call, at)
                    }) {
                        found.push((index, image));
                        false
                    } else {
                        true
                    }
                });
                if wants.is_empty() {
                    break;
                }
            }
        }
        if !ask.media_over.is_empty() && !found.is_empty() {
            let newest = self
                .latest_media_reply(reference, session, budget, &checked_replies)
                .await;
            for (_, image) in &mut found {
                image.answered = newest.is_some_and(|reply| reply > image.ordinal);
            }
        }
        found.sort_unstable_by_key(|(index, _)| *index);
        Ok(found.into_iter().map(|(_, image)| image).collect())
    }

    async fn latest_media_reply(
        &self,
        reference: &str,
        session: &SessionRecord,
        budget: &mut ReadBudget,
        checked: &HashMap<u64, bool>,
    ) -> Option<u64> {
        const PAGE: u32 = 32;
        const PAGES: usize = 4;
        let mut before = u64::MAX;
        for _ in 0..PAGES {
            let page = self
                .store
                .read(reference, |tx| {
                    tx.media_reply_page(&session.lineage, before, PAGE)
                })
                .ok()?;
            before = page.last()?.0;
            for (ordinal, mid, assistant) in page {
                if !assistant {
                    continue;
                }
                let finished = if let Some(&known) = checked.get(&ordinal) {
                    known
                } else {
                    let row = budget.row(self, reference, session, mid).await.ok()??;
                    is_finished_reply(&session.harness, &row.value)
                };
                if finished {
                    return Some(ordinal);
                }
            }
        }
        // Request-wide limits never remove media without proof of a later reply.
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use serde_json::json;

    use super::*;
    use crate::runner::compaction::rig::{Rig, Shape};
    use crate::runner::effort_catalog::MediaFacts;

    #[tokio::test]
    async fn indexed_media_fallback_bounds_body_high_water_and_total_reads() {
        const LARGE_TEXT: usize = 4096;
        const CAP: usize = 18_000;
        let shape = Shape::Opencode2;
        let mut inventory = Vec::new();
        let mut rows = Vec::new();
        for n in 0..24 {
            let mut row = shape.prompt(n, 1000 + n as u64).remove(0);
            row["text"] = json!("x".repeat(LARGE_TEXT));
            row["files"] = json!([{"mime":"image/png","data":"cG5n","source":{"type":"inline"}}]);
            inventory.push(json!({"mid":row["id"],"part":"media:0","wire_bytes":130}));
            rows.push(row);
        }
        let rig = Rig::new(shape, rows).await;
        rig.index();
        rig.host.messages.store(0, Ordering::Relaxed);
        let ask = Ask::parse(&json!({"ask":super::super::REASON, "phase":"fallback",
            "inventory":inventory, "request_bytes":4000, "media_over":[]}))
        .unwrap();
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let mut budget = ReadBudget::new(CAP);
        let found = rig
            .runner
            .collect_media_candidates(&rig.key, &session, &ask, &mut budget)
            .await
            .unwrap();
        assert_eq!(found.len(), 4);
        assert_eq!(
            rig.host.messages.load(Ordering::Relaxed),
            4,
            "after the byte budget is exhausted the host must not be read again"
        );
        let peak = budget.largest_live_body.get();
        assert!(
            (LARGE_TEXT..LARGE_TEXT + 512).contains(&peak),
            "one row and one decoded image, got {peak} bytes"
        );
        let answer = json!(super::super::replacements(
            &MediaFacts {
                image_bytes: Some(1),
                ..Default::default()
            },
            &ask,
            found
        ));
        assert_eq!(answer["media_replacements"].as_array().unwrap().len(), 4);
        assert_eq!(answer["media_replacements"][0]["mid"], inventory[0]["mid"]);
    }
}
