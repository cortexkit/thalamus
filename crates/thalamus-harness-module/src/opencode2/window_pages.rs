use super::{fetch_budget, finished, Held, Opencode2Host, ReadError, Row, TRANSCRIPT_PAGE};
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
        budget: &mut fetch_budget::Budget,
    ) -> Result<Option<(Vec<Row>, usize, usize)>, ReadError> {
        let Some((at, cursor)) = held.older_pages.first() else {
            return Ok(None);
        };
        let (overlap, suffix) = held.rows.split_at(*at);
        let mut overlap = overlap.iter().rev();
        let suffix_ids: HashSet<_> = suffix.iter().filter_map(|row| row["id"].as_str()).collect();
        let Ok(client) = self.client().await else {
            return Ok(None);
        };
        if self.launched_at_ms(&client).await != held.launched_at_ms {
            return Ok(None);
        }

        let mut cursor = cursor.clone();
        let mut seen = HashSet::from([cursor.clone()]);
        let mut prefix = Vec::new();
        loop {
            let limit = budget.limit(TRANSCRIPT_PAGE);
            if limit == 0 || budget.bytes_left() == 0 {
                return Err(self.window_budget_exhausted(native, budget).await);
            }
            let (rows, cursors, bytes) = match client
                .messages_bounded(native, "desc", Some(&cursor), limit, budget.bytes_left())
                .await
            {
                Ok(page) => page,
                Err(thalamus_harness_opencode::http::ClientError::TooLarge) => {
                    return Err(self.window_budget_exhausted(native, budget).await)
                }
                Err(_) => return Ok(None),
            };
            if !budget.charge(bytes, rows.len()) {
                return Err(self.window_budget_exhausted(native, budget).await);
            }
            for row in rows {
                let Some(id) = row["id"].as_str() else {
                    return Ok(None);
                };
                if id == after {
                    if overlap.next().is_some() {
                        return Ok(None);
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
                    return Ok(Some((rows, seen.len(), read + 1)));
                }
                // The cursor may overlap the kept rows if we trimmed between page
                // boundaries. Reject a changed overlap or a page that repeats the suffix.
                if suffix_ids.contains(id)
                    || overlap.next().is_some_and(|kept| kept["id"] != row["id"])
                {
                    return Ok(None);
                }
                prefix.push(row);
            }
            let Some(next) = fetch_budget::continuation(&cursors, &mut seen)
                .map_err(|_| ReadError::TransportUnavailable)?
            else {
                return Ok(None);
            };
            cursor = next;
        }
    }
}
