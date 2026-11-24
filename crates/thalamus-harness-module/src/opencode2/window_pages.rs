use super::{finished, Held, Opencode2Host, Row, TRANSCRIPT_PAGE};
use std::collections::HashSet;

impl Opencode2Host {
    /// Read an older part of a window without fetching its already kept suffix. A cursor
    /// is usable only while its boundary row is kept, and the read must still reach the
    /// requested anchor. If the cursor can't be used, the caller reads from the newest
    /// page as usual.
    pub(super) async fn read_before_kept(
        &self,
        native: &str,
        after: &str,
        held: &Held,
    ) -> Option<(Vec<Row>, usize, usize)> {
        let (at, cursor) = held.older_pages.first()?;
        let (overlap, suffix) = held.rows.split_at(*at);
        let mut overlap = overlap.iter().rev();
        let suffix_ids: HashSet<_> = suffix.iter().filter_map(|row| row["id"].as_str()).collect();
        let client = self.client().await.ok()?;
        if self.launched_at_ms(&client).await != held.launched_at_ms {
            return None;
        }

        let mut cursor = cursor.clone();
        let mut seen = HashSet::new();
        let mut prefix = Vec::new();
        while seen.insert(cursor.clone()) {
            let (rows, cursors) = client
                .messages(native, "desc", Some(&cursor), TRANSCRIPT_PAGE)
                .await
                .ok()?;
            for row in rows {
                let id = row["id"].as_str()?;
                if id == after {
                    if overlap.next().is_some() {
                        return None;
                    }
                    prefix.reverse();
                    let read = prefix.len();
                    let mut rows: Vec<_> = finished(prefix, held.launched_at_ms)
                        .into_iter()
                        .map(Row::new)
                        .collect();
                    // An unfinished reply stops a normal read before the suffix too.
                    if rows.len() == read {
                        rows.extend_from_slice(suffix);
                    }
                    return Some((rows, seen.len(), read + 1));
                }
                // The cursor may overlap the kept rows if we trimmed between page
                // boundaries. Reject a changed overlap or a page that repeats the suffix.
                if suffix_ids.contains(id)
                    || overlap.next().is_some_and(|kept| kept["id"] != row["id"])
                {
                    return None;
                }
                prefix.push(row);
            }
            cursor = cursors["next"].as_str()?.to_owned();
        }
        None
    }
}
