//! One row per picture of an Antigravity step ([`crate::runner::step_pictures`]).
//!
//! The rows are written in the transaction that stores the step. Each names the digest of the
//! step it was taken from: after an undo the agent gives a step's id to another one, and the
//! rows of the old step must not show on it. The table holds no bytes.

use super::{params, OptionalExtension, Tx};
use crate::runner::step_pictures::{Owner, StepPicture, StepPictures};
use crate::sqlite_integer::{read_u64, sql_i64};
use serde_json::Value;

impl Tx<'_> {
    /// Keep `found`, the pictures of step `mid`, whose stored body has the digest `step`.
    pub fn put_step_pictures(
        &self,
        mid: &str,
        step: &str,
        found: &StepPictures,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_step_picture WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, mid],
        )?;
        for (place, picture) in found.pictures.iter().enumerate() {
            self.tx.execute(
                "INSERT INTO harness_runner_step_picture
                 (session_ref,mid,place,step_digest,owner,line,mime,size,sha256,width,height,body_digest,part_digest)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
                params![
                    self.session_ref,
                    mid,
                    sql_i64(place)?,
                    step,
                    found.owner.stored(),
                    picture.line.map(sql_i64).transpose()?,
                    picture.mime,
                    sql_i64(picture.size)?,
                    picture.sha256,
                    picture.width.map(sql_i64).transpose()?,
                    picture.height.map(sql_i64).transpose()?,
                    found.body_digest,
                    picture.part_digest,
                ],
            )?;
        }
        Ok(())
    }

    /// Whether any step of the session has pictures, so that a read of a chat without them asks
    /// nothing else.
    pub(crate) fn has_step_pictures(&self) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_step_picture WHERE session_ref=?1)",
            )?
            .query_row([self.session_ref], |row| row.get(0))
    }

    /// The pictures of step `mid`, with the digest of the step they were taken from.
    fn step_picture_rows(&self, mid: &str) -> rusqlite::Result<Option<(String, StepPictures)>> {
        let mut query = self.tx.prepare_cached(
            "SELECT step_digest,owner,line,mime,size,sha256,width,height,body_digest,part_digest
             FROM harness_runner_step_picture WHERE session_ref=?1 AND mid=?2 ORDER BY place",
        )?;
        let mut rows = query.query(params![self.session_ref, mid])?;
        let mut found: Option<(String, StepPictures)> = None;
        while let Some(row) = rows.next()? {
            let number = |at: usize| -> rusqlite::Result<Option<u64>> {
                let number: Option<i64> = row.get(at)?;
                Ok(number.and_then(|number| u64::try_from(number).ok()))
            };
            let picture = StepPicture {
                line: number(2)?.and_then(|line| usize::try_from(line).ok()),
                mime: row.get(3)?,
                size: read_u64(row, 4)?,
                sha256: row.get(5)?,
                width: number(6)?,
                height: number(7)?,
                part_digest: row.get(9)?,
            };
            match &mut found {
                Some((_, found)) => found.pictures.push(picture),
                None => {
                    let owner: String = row.get(1)?;
                    let owner = Owner::from_stored(&owner).ok_or_else(|| {
                        rusqlite::Error::InvalidParameterName(format!("picture owner {owner}"))
                    })?;
                    found = Some((
                        row.get(0)?,
                        StepPictures {
                            owner,
                            body_digest: row.get(8)?,
                            pictures: vec![picture],
                        },
                    ));
                }
            }
        }
        Ok(found)
    }

    /// The pictures of step `mid`, whose stored body has the digest `step`.
    pub(crate) fn step_pictures(
        &self,
        mid: &str,
        step: &str,
    ) -> rusqlite::Result<Option<StepPictures>> {
        Ok(self
            .step_picture_rows(mid)?
            .filter(|(taken_from, _)| taken_from == step)
            .map(|(_, found)| found))
    }

    /// Put the pictures on `steps`, bodies as the harness's store holds them.
    pub(crate) fn show_step_pictures<'a>(
        &self,
        steps: impl IntoIterator<Item = &'a mut Value>,
    ) -> rusqlite::Result<()> {
        if !self.has_step_pictures()? {
            return Ok(());
        }
        for step in steps {
            let Some(mid) = step["id"].as_str().filter(|_| step["role"] == "user") else {
                continue;
            };
            let Some((taken_from, found)) = self.step_picture_rows(mid)? else {
                continue;
            };
            if super::harness_content::is_digest_of(step, &taken_from) {
                found.show(step);
            }
        }
        Ok(())
    }

    /// A step of `lineage` that shows the picture `sha256`: its id, the picture's place in it,
    /// and the picture's type and size.
    pub(crate) fn step_picture_with(
        &self,
        lineage: &str,
        sha256: &str,
    ) -> rusqlite::Result<Option<(String, usize, String, u64)>> {
        self.tx
            .query_row(
                "SELECT p.mid,p.place,p.mime,p.size
                 FROM harness_runner_step_picture p INDEXED BY harness_runner_step_picture_bytes
                 JOIN harness_runner_entry e ON e.session_ref=p.session_ref AND e.lineage=?2
                      AND e.mid=p.mid AND e.entry_digest=p.step_digest
                 WHERE p.session_ref=?1 AND p.sha256=?3 LIMIT 1",
                params![self.session_ref, lineage, sha256],
                |row| {
                    let place = usize::try_from(read_u64(row, 1)?)
                        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(1, i64::MAX))?;
                    Ok((row.get(0)?, place, row.get(2)?, read_u64(row, 3)?))
                },
            )
            .optional()
    }
}
