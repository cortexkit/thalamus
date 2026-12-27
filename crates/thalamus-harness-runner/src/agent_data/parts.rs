//! Moving a chat's sealed parts to another computer.
//!
//! After its first change of harness a chat's older messages lie only in sealed files
//! ([`crate::runner::closed`]). Each part is a piece of the agent's data with a reference of its
//! own ([`REF_KIND`]), beside the reference of the live session. Its files travel as they are, in
//! an Engram container that is filled for one move ([`stream`]) and emptied after it. No key
//! travels: a computer that can take the part in has the storage key since it was paired.
//!
//! [`send`] is the half of the computer that the chat leaves, [`receive`] the other one.
//! [`hold`] keeps the files of a part unchanged from the moment a cut takes it until that cut is
//! over.

use cortexkit_role_agent_data::refs::{Ref, Refs};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use thalamus_harness_archive::{SealedPart, HARNESSES, MODEL_RUNNER, SESSIONS_FORMAT};

use crate::agent_streams::{discard, door::Digest};

pub(crate) mod hold;
pub(crate) mod receive;
pub(crate) mod send;
#[cfg(any(test, feature = "test-seams"))]
pub mod stops;
pub(crate) mod stream;

/// Whether this build moves sealed parts to another computer. While it doesn't, `describe`
/// leaves their reference kind out, a cut that names one is refused as one with any unknown kind,
/// and a chat that needs its parts doesn't move.
pub const MOVES_SEALED_PARTS: bool = false;

/// The reference kind of this module's parts. The reference is the part's locator.
pub const REF_KIND: &str = "thalamus-sealed-part";
/// The kind of the parts that Model Runner wrote, which it moves itself.
const MODEL_RUNNER_REF_KIND: &str = "broca-sealed-part";
/// What stands in the place of the harness in the name of a part's container.
const CONTAINER_HARNESS: &str = "sealed-part";

/// The record that this computer fills a part's container for a cut, and once it is full, up to
/// where. The container's name follows.
const SENT: &str = "internal.part_sent:";
/// The record of a part that a cut brought here.
const ARRIVED: &str = "internal.part_arrived:";
/// The references that a `prepare` named beside its own.
const OTHERS: &str = "internal.prepare_others";

/// The Engram container of the part at `locator`.
pub fn container(locator: &str) -> String {
    crate::runner::route_session_ref(CONTAINER_HARNESS, locator)
}

/// The name a move gives the sealed session format with `number`.
fn session_format(number: u64) -> String {
    format!("broca-sessions/{number}")
}

/// The format of the parts that this build sends.
pub(crate) fn write_format() -> String {
    session_format(SESSIONS_FORMAT)
}

/// The formats of the parts that this build takes in.
pub(crate) fn read_formats() -> Vec<String> {
    (1..=SESSIONS_FORMAT).map(session_format).collect()
}

/// How a cut names `part`. `None` for a part of a module that this build doesn't know.
pub(crate) fn reference(part: &SealedPart) -> Option<Ref> {
    let kind = match part.store.as_str() {
        HARNESSES => REF_KIND,
        MODEL_RUNNER => MODEL_RUNNER_REF_KIND,
        _ => return None,
    };
    Some(Ref::new(kind, &part.locator))
}

pub(crate) fn is_part(reference: &Ref) -> bool {
    reference.ref_kind == REF_KIND
}

/// The locators of the parts among `refs`.
pub(crate) fn locators(refs: &Refs) -> impl Iterator<Item = &str> {
    let parts = refs.iter().filter(|reference| is_part(reference));
    parts.map(|reference| reference.r#ref.as_str())
}

/// How far a cut's container was filled.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Sent {
    pub digest: Digest,
}

/// A part that a cut brought here. It outlives the cut, because it says whose part it is.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Arrived {
    pub header: stream::Header,
    /// The sealed session's name in the archive.
    pub name: String,
    /// Its files are being put in place, so the cut can only go forward.
    pub started: bool,
    /// The session that goes on writing the part hasn't arrived yet, so nothing else here says
    /// that the part is in use.
    pub awaits_writer: bool,
}

fn row<T: DeserializeOwned>(conn: &Connection, cut: &str, op: &str) -> rusqlite::Result<Option<T>> {
    let found = conn
        .query_row(
            "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
            [cut, op],
            |row| super::cuts::read_json::<Option<T>>(row, 0),
        )
        .optional()?;
    Ok(found.flatten())
}

fn put_row(conn: &Connection, cut: &str, op: &str, value: &impl Serialize) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO runner_move_reply VALUES (?1,?2,'null',?3)
         ON CONFLICT(cut_id,op) DO UPDATE SET reply=excluded.reply",
        params![cut, op, super::value(value).to_string()],
    )?;
    Ok(())
}

/// This computer starts to fill `container` for `cut`.
pub(crate) fn sending(conn: &Connection, cut: &str, container: &str) -> rusqlite::Result<()> {
    put_row(conn, cut, &format!("{SENT}{container}"), &None::<Sent>)
}

pub(crate) fn sent(
    conn: &Connection,
    cut: &str,
    container: &str,
) -> rusqlite::Result<Option<Sent>> {
    row(conn, cut, &format!("{SENT}{container}"))
}

pub(crate) fn put_sent(
    conn: &Connection,
    cut: &str,
    container: &str,
    sent: &Sent,
) -> rusqlite::Result<()> {
    put_row(conn, cut, &format!("{SENT}{container}"), sent)
}

/// `cut` needs the containers that this computer filled for it no longer: owe their discard.
pub(crate) fn discard_sent(conn: &Connection, cut: &str, now: u64) -> rusqlite::Result<bool> {
    let containers: Vec<String> = conn
        .prepare(
            "SELECT substr(op,length(?2)+1) FROM runner_move_reply
             WHERE cut_id=?1 AND substr(op,1,length(?2))=?2",
        )?
        .query_map([cut, SENT], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for container in &containers {
        discard::owe(conn, container, true, now)?;
        conn.execute(
            "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
            params![cut, format!("{SENT}{container}")],
        )?;
    }
    Ok(!containers.is_empty())
}

/// Whether a cut that isn't over fills or filled `container` here.
pub(crate) fn is_sending(conn: &Connection, container: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_reply r JOIN runner_move_cut c USING(cut_id)
         WHERE r.op=?1 AND c.step IN ('none','prepared','exported'))",
        [format!("{SENT}{container}")],
        |row| row.get(0),
    )
}

pub(crate) fn arrived(
    conn: &Connection,
    cut: &str,
    container: &str,
) -> rusqlite::Result<Option<Arrived>> {
    row(conn, cut, &format!("{ARRIVED}{container}"))
}

pub(crate) fn put_arrived(
    conn: &Connection,
    cut: &str,
    container: &str,
    arrived: &Arrived,
) -> rusqlite::Result<()> {
    put_row(conn, cut, &format!("{ARRIVED}{container}"), arrived)
}

/// How the part of `container` came from another computer, by the last cut that brought it.
pub(crate) fn arrived_last(
    conn: &Connection,
    container: &str,
) -> rusqlite::Result<Option<Arrived>> {
    conn.query_row(
        "SELECT r.reply FROM runner_move_reply r JOIN runner_move_cut c USING(cut_id)
         WHERE r.op=?1 AND c.step='activated'",
        [format!("{ARRIVED}{container}")],
        |row| super::cuts::read_json(row, 0),
    )
    .optional()
}

/// The session that goes on writing the part of `container` is here: from now on its own
/// records say whether the part is in use.
pub(crate) fn writer_arrived(conn: &Connection, container: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE runner_move_reply SET reply=json_set(reply,'$.awaits_writer',json('false'))
         WHERE op=?1",
        [format!("{ARRIVED}{container}")],
    )?;
    Ok(())
}

/// Forget what cuts before `cut` noted of the part of `container`.
pub(crate) fn forget_earlier(
    conn: &Connection,
    container: &str,
    cut: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_move_reply WHERE op=?1 AND cut_id<>?2",
        params![format!("{ARRIVED}{container}"), cut],
    )?;
    Ok(())
}

/// Forget how the part of `container` came here: it is deleted, or its cut was given up.
pub(crate) fn forget_arrived(
    conn: &Connection,
    container: Option<&str>,
    cut: Option<&str>,
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_move_reply WHERE (?1 IS NOT NULL OR ?2 IS NOT NULL)
           AND substr(op,1,length(?3))=?3
           AND (?1 IS NULL OR op=?3||?1) AND (?2 IS NULL OR cut_id=?2)",
        params![container, cut, ARRIVED],
    )?;
    Ok(())
}

/// Staged parts explicitly tied to a chat that is still writing them. Parts with no
/// writer belong to the cut as a whole and stay until its last chat goes.
pub(super) fn arriving_for(
    conn: &Connection,
    cut: &str,
    session: &str,
) -> rusqlite::Result<Vec<String>> {
    conn.prepare(
        "SELECT substr(op,length(?2)+1) FROM runner_move_reply
         WHERE cut_id=?1 AND substr(op,1,length(?2))=?2
           AND json_extract(reply,'$.header.run_by.session')=?3",
    )?
    .query_map(params![cut, ARRIVED, session], |row| row.get(0))?
    .collect()
}

/// The references that the first `prepare` of `cut` named beside its own.
pub(super) fn others(conn: &Connection, cut: &str) -> rusqlite::Result<Option<Refs>> {
    row(conn, cut, OTHERS)
}

pub(crate) fn put_others(
    conn: &Connection,
    cut: &str,
    others: Option<&Refs>,
) -> rusqlite::Result<()> {
    put_row(conn, cut, OTHERS, &others)
}

/// The parts that a cut that isn't over holds, by cut.
pub(crate) fn held(conn: &Connection) -> rusqlite::Result<Vec<(String, String)>> {
    let cuts: Vec<(String, Refs)> = conn
        .prepare(
            "SELECT cut_id,refs FROM runner_move_cut
             WHERE step IN ('none','prepared','exported','imported') AND instr(refs,?1)>0",
        )?
        .query_map([REF_KIND], |row| {
            Ok((row.get(0)?, super::cuts::read_json(row, 1)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let parts = cuts.iter().flat_map(|(cut, refs)| {
        locators(refs).map(move |locator| (cut.clone(), locator.to_owned()))
    });
    Ok(parts.collect())
}
