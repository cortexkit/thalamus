use super::{db, rows, Change, ChangeMark, Error, OpenCodeChat, Result};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};

pub const KEPT_PAGE_BYTES: usize = 4 << 20;

pub struct KeptPage {
    pub texts: Vec<String>,
    pub set: String,
    pub next: Option<usize>,
}

#[derive(Deserialize, Serialize)]
struct Cursor {
    mark: ChangeMark,
    view: String,
    from: usize,
    after: Option<i64>,
    last_id: Option<String>,
    lower: Option<i64>,
    until: i64,
}

impl OpenCodeChat {
    /// Validate the two ends of the kept range and read only this page in the same store
    /// snapshot. The continuation seeks by the last returned sequence, not by SQL OFFSET.
    /// `None` means the request no longer names this snapshot or range.
    pub fn kept_page(
        &self,
        marker: &str,
        cut: Option<&str>,
        view: &str,
        from: usize,
        set: Option<&str>,
    ) -> Result<Option<KeptPage>> {
        self.store.0.read(|conn, layout, epoch| {
            let mark = db::mark(conn, layout, epoch, &self.id)?;
            let point = |id: &str| {
                conn.query_row(
                    "SELECT seq FROM session_message WHERE id=?1 AND session_id=?2",
                    params![id, self.id],
                    |row| row.get::<_, i64>(0),
                )
                .optional()
            };
            let Some(until) = point(marker)? else {
                return Ok(None);
            };
            let lower = match cut {
                Some(id) => match point(id)? {
                    Some(seq) => Some(seq),
                    None => return Ok(None),
                },
                None => None,
            };
            let mut cursor = match set {
                Some(token) => {
                    let Ok(mut cursor) = serde_json::from_str::<Cursor>(token) else {
                        return Ok(None);
                    };
                    if cursor.view != view
                        || cursor.until != until
                        || cursor.lower != lower
                        || cursor.from != from
                        || cursor.after < lower
                        || from > 0 && cursor.after.is_none_or(|after| after >= until)
                    {
                        return Ok(None);
                    }
                    match mark.compare(cursor.mark) {
                        Change::Unchanged => {}
                        Change::CheckBoundary if mark.session_event().is_some() => {
                            // Another chat can write between pages. If this chat's event
                            // counter and boundary did not change, keep reading its range.
                            let Some(last) = &cursor.last_id else {
                                return Ok(None);
                            };
                            if point(last)? != cursor.after {
                                return Ok(None);
                            }
                        }
                        _ => return Ok(None),
                    }
                    cursor.mark = mark;
                    cursor
                }
                None if from == 0 => Cursor {
                    mark,
                    view: view.into(),
                    from,
                    after: lower,
                    last_id: None,
                    lower,
                    until,
                },
                None => return Ok(None),
            };
            let mut query = if cursor.after.is_some() {
                conn.prepare(
                    "SELECT id, type, seq, data FROM session_message
                    WHERE session_id=?1 AND seq<?2 AND seq>?3 ORDER BY seq",
                )?
            } else {
                conn.prepare(
                    "SELECT id, type, seq, data FROM session_message
                    WHERE session_id=?1 AND seq<?2 ORDER BY seq",
                )?
            };
            let mut rows = if let Some(after) = cursor.after {
                query.query(params![self.id, until, after])?
            } else {
                query.query(params![self.id, until])?
            };
            let (mut texts, mut bytes, mut more) = (Vec::new(), 0, false);
            while let Some(row) = rows.next()? {
                #[cfg(any(test, feature = "test-seams"))]
                self.store.0.count_hydration();
                let row = rows::hydrate(conn, layout, &self.id, rows::stored(row)?)?;
                let text = row
                    .json
                    .map_err(|why| Error::new(why.code, why.reference))?;
                if !texts.is_empty() && bytes + text.len() > KEPT_PAGE_BYTES {
                    more = true;
                    break;
                }
                bytes += text.len();
                cursor.after = Some(row.seq);
                cursor.last_id = Some(row.id);
                texts.push(text);
            }
            cursor.from += texts.len();
            Ok(Some(KeptPage {
                texts,
                set: serde_json::to_string(&cursor)?,
                next: more.then_some(cursor.from),
            }))
        })
    }
}
