//! How much heap each of a journal's structures holds, estimated from what each holds and
//! its capacity, for the step-cost measurement's memory report
//! (`runner::tests_claude_code::step_cost`). A hash table counts its slots and control
//! bytes at its capacity, plus what each key and value owns.
use super::*;
use std::mem::size_of;

/// What a value owns on the heap, beyond its own size.
trait Owned {
    fn owned(&self) -> usize;
}

impl Owned for String {
    fn owned(&self) -> usize {
        self.capacity()
    }
}

impl<T: Owned> Owned for Option<T> {
    fn owned(&self) -> usize {
        self.as_ref().map_or(0, Owned::owned)
    }
}

impl<T: Owned> Owned for Vec<T> {
    fn owned(&self) -> usize {
        self.capacity() * size_of::<T>() + self.iter().map(Owned::owned).sum::<usize>()
    }
}

impl<A: Owned, B: Owned> Owned for (A, B) {
    fn owned(&self) -> usize {
        self.0.owned() + self.1.owned()
    }
}

macro_rules! owns_nothing {
    ($($kind:ty),*) => {
        $(impl Owned for $kind {
            fn owned(&self) -> usize {
                0
            }
        })*
    };
}

owns_nothing!(
    Hash,
    usize,
    u64,
    Span,
    Role,
    &'static str,
    Instant,
    DispatchMark
);

impl Owned for Piece {
    fn owned(&self) -> usize {
        0
    }
}

impl Owned for Indexed {
    fn owned(&self) -> usize {
        self.role.owned()
            + match &self.source {
                Source::Rows(spans) => spans.owned(),
                Source::Blob(_) | Source::Trimmed { .. } | Source::Piece { .. } => 0,
            }
    }
}

impl Owned for Settled {
    fn owned(&self) -> usize {
        self.mid.owned() + self.hash_mid.owned()
    }
}

impl Owned for AssistantIds {
    fn owned(&self) -> usize {
        self.ordered.owned() + table(&self.position)
    }
}

impl Owned for Request {
    fn owned(&self) -> usize {
        self.id.owned() + self.base.owned() + self.tail.owned() + self.model.owned()
    }
}

impl Owned for Boundary {
    fn owned(&self) -> usize {
        self.uuid.owned() + self.marker.owned()
    }
}

impl Owned for std::collections::BTreeSet<String> {
    fn owned(&self) -> usize {
        // A B-tree's nodes hold up to eleven keys; count each key's slot once.
        self.len() * size_of::<String>() + self.iter().map(Owned::owned).sum::<usize>()
    }
}

fn table<K: Owned, V: Owned>(map: &HashMap<K, V>) -> usize {
    map.capacity() * (size_of::<(K, V)>() + 1)
        + map
            .iter()
            .map(|(key, value)| key.owned() + value.owned())
            .sum::<usize>()
}

fn set<K: Owned>(set: &std::collections::HashSet<K>) -> usize {
    set.capacity() * (size_of::<K>() + 1) + set.iter().map(Owned::owned).sum::<usize>()
}

impl Journal {
    /// The estimated heap bytes each structure of the journal holds, by its field's name,
    /// largest first, with how many items each holds.
    pub(crate) fn heap_sizes(&self) -> Vec<(&'static str, usize, usize)> {
        let empty = Vec::new();
        let settled = self.settled.as_ref().unwrap_or(&empty);
        let index = &self.settled_index;
        let mut sizes = vec![
            ("messages", table(&self.messages), self.messages.len()),
            (
                "assistant_ids",
                table(&self.assistant_ids),
                self.assistant_ids.len(),
            ),
            (
                "assistant_bodies",
                table(&self.assistant_bodies),
                self.assistant_bodies.len(),
            ),
            (
                "assistant_rows",
                table(&self.assistant_rows),
                self.assistant_rows.len(),
            ),
            (
                "assistant_blocks",
                table(&self.assistant_blocks),
                self.assistant_blocks.len(),
            ),
            (
                "tool_messages",
                table(&self.tool_messages),
                self.tool_messages.len(),
            ),
            (
                "latest_tool_message",
                table(&self.latest_tool_message),
                self.latest_tool_message.len(),
            ),
            (
                "tool_results",
                table(&self.tool_results),
                self.tool_results.len(),
            ),
            (
                "visible_fingerprints",
                table(&self.visible_fingerprints),
                self.visible_fingerprints.len(),
            ),
            (
                "assistants_by_fingerprint",
                table(&self.assistants_by_fingerprint),
                self.assistants_by_fingerprint.len(),
            ),
            (
                "unlinked_blobs",
                set(&self.unlinked_blobs),
                self.unlinked_blobs.len(),
            ),
            ("requests", self.requests.owned(), self.requests.len()),
            ("by_id", table(&self.by_id), self.by_id.len()),
            ("deliveries", table(&self.deliveries), self.deliveries.len()),
            ("replies", table(&self.replies), self.replies.len()),
            ("reply_ids", table(&self.reply_ids), self.reply_ids.len()),
            (
                "unjournalled",
                table(&self.unjournalled),
                self.unjournalled.len(),
            ),
            (
                "latest",
                self.latest.as_ref().map_or(0, Owned::owned),
                self.latest.as_ref().map_or(0, Vec::len),
            ),
            (
                "open_index.entries",
                self.open_index.entries.owned(),
                self.open_index.entries.len(),
            ),
            (
                "open_index.positions",
                table(&self.open_index.positions),
                self.open_index.positions.len(),
            ),
            (
                "open_index.by_mid",
                table(&self.open_index.by_mid),
                self.open_index.by_mid.len(),
            ),
            (
                "open_index.missing",
                self.open_index.missing.len() * size_of::<usize>(),
                self.open_index.missing.len(),
            ),
            ("host_rows", table(&self.host_rows), self.host_rows.len()),
            (
                "user_stretch",
                self.user_stretch.owned(),
                self.user_stretch.len(),
            ),
            (
                "marker_stretches",
                self.marker_stretches.owned(),
                self.marker_stretches.len(),
            ),
            ("ambiguous", set(&self.ambiguous), self.ambiguous.len()),
            ("settled", settled.owned(), settled.len()),
            (
                "settled_index.positions",
                table(&index.positions),
                index.positions.len(),
            ),
            ("settled_index.at", table(&index.at), index.at.len()),
            (
                "settled_index.roles",
                index.roles.owned(),
                index.roles.len(),
            ),
            (
                "settled_index.unroled",
                index.unroled.owned(),
                index.unroled.len(),
            ),
            ("boundaries", self.boundaries.owned(), self.boundaries.len()),
            ("unmerged", table(&self.unmerged), self.unmerged.len()),
            (
                "moved_pieces",
                table(&self.moved_pieces),
                self.moved_pieces.len(),
            ),
            ("carried_at", table(&self.carried_at), self.carried_at.len()),
            (
                "repeat_carried_at",
                table(&self.repeat_carried_at),
                self.repeat_carried_at.len(),
            ),
            ("part_ids", table(&self.part_ids), self.part_ids.len()),
            ("unhanded", self.unhanded.owned(), self.unhanded.len()),
        ];
        sizes.sort_by_key(|(_, bytes, _)| std::cmp::Reverse(*bytes));
        sizes
    }
}
