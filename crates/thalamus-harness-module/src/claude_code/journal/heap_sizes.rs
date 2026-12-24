//! How much heap each of a journal's structures holds, estimated from what each holds and
//! its capacity, for the step-cost measurement's memory report
//! (`runner::tests_claude_code::step_cost`) and the test that bounds it. A hash table counts
//! its slots and control bytes at its capacity; what its keys and values own is added where
//! they own anything.
use super::*;

pub(super) fn list<T>(list: &Vec<T>) -> usize {
    list.capacity() * size_of::<T>()
}

pub(super) fn table<K, V>(map: &HashMap<K, V>) -> usize {
    // A table keeps an eighth of its slots empty, and its capacity leaves them out.
    let slots = map.capacity().div_ceil(7) * 8;
    slots * (size_of::<(K, V)>() + 1)
}

fn set<K>(set: &HashSet<K>) -> usize {
    set.capacity().div_ceil(7) * 8 * (size_of::<K>() + 1)
}

fn places<K>(map: &HashMap<K, Places>) -> usize {
    let lists = map.values().filter_map(|places| match places {
        Places::One(_) => None,
        Places::Many(positions) => Some(size_of::<Vec<u32>>() + list(positions)),
    });
    table(map) + lists.sum::<usize>()
}

impl Journal {
    /// The estimated heap bytes each structure of the journal holds, by its field's name,
    /// largest first, with how many items each holds.
    pub(crate) fn heap_sizes(&self) -> Vec<(&'static str, usize, usize)> {
        let empty = Vec::new();
        let settled = self.settled.as_ref().unwrap_or(&empty);
        let latest = self.latest.as_ref().map_or(0, list);
        let stretches: usize = self.marker_stretches.iter().map(list).sum();
        let parts: usize = self
            .part_ids
            .values()
            .map(|parts| {
                let ids = parts.iter().flatten().map(String::capacity);
                list(parts) + ids.sum::<usize>()
            })
            .sum();
        let mut sizes = self.index.heap_sizes();
        sizes.extend([
            (
                "unlinked_blobs",
                set(&self.unlinked_blobs),
                self.unlinked_blobs.len(),
            ),
            ("latest", latest, self.latest.as_ref().map_or(0, Vec::len)),
            (
                "open_index.entries",
                list(&self.open_index.entries),
                self.open_index.entries.len(),
            ),
            (
                "open_index.positions",
                places(&self.open_index.positions),
                self.open_index.positions.len(),
            ),
            (
                "open_index.by_mid",
                places(&self.open_index.by_mid),
                self.open_index.by_mid.len(),
            ),
            ("host_rows", table(&self.host_rows), self.host_rows.len()),
            (
                "user_stretch",
                list(&self.user_stretch),
                self.user_stretch.len(),
            ),
            (
                "marker_stretches",
                list(&self.marker_stretches) + stretches,
                self.marker_stretches.len(),
            ),
            ("ambiguous", set(&self.ambiguous), self.ambiguous.len()),
            ("settled", list(settled), settled.len()),
            (
                "settled_index.at",
                table(&self.settled_index.at),
                self.settled_index.at.len(),
            ),
            (
                "settled_index.unheld",
                list(&self.settled_index.unheld),
                self.settled_index.unheld.len(),
            ),
            ("boundaries", list(&self.boundaries), self.boundaries.len()),
            ("unmerged", table(&self.unmerged), self.unmerged.len()),
            (
                "moved_pieces",
                table(&self.moved_pieces),
                self.moved_pieces.len(),
            ),
            (
                "repeat_carried_at",
                table(&self.repeat_carried_at),
                self.repeat_carried_at.len(),
            ),
            (
                "part_ids",
                table(&self.part_ids) + parts,
                self.part_ids.len(),
            ),
            ("unhanded", list(&self.unhanded), self.unhanded.len()),
        ]);
        sizes.sort_by_key(|(_, bytes, _)| std::cmp::Reverse(*bytes));
        sizes
    }
}
