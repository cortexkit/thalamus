//! Durable switch state on the existing agent-move cut and reply tables.

#[cfg(any(test, feature = "test-seams"))]
use super::Files;
use super::{Direction, Value, ANTIGRAVITY, CLAUDE_CODE, FREEZE, INSTALL_VIEW, OPENCODE2, PI};
use crate::runner::store::sealed_moves;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
#[cfg(any(test, feature = "test-seams"))]
use serde_json::json;
use std::collections::BTreeMap;
use uuid::Uuid;

// These on-disk keys identify both old copies and sealed imports through upgrades and rollbacks.
const FORWARD: &str = "harness_move.translate";
const REVERSE: &str = "harness_move.translate.opencode2";
// Builds before Antigravity moves don't look up these; abort an open one before rolling back.
const TO_ANTIGRAVITY: &str = "harness_move.translate.antigravity";
// The same holds for builds before moves to Pi.
const TO_PI: &str = "harness_move.translate.pi";

pub fn owns_cut(tx: &Connection, cut_id: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_reply WHERE cut_id=?1 AND op IN (?2,?3,?4,?5,?6))
             OR EXISTS(SELECT 1 FROM harness_runner_sealed_move WHERE cut_id=?1)",
        params![cut_id, FORWARD, REVERSE, FREEZE, TO_ANTIGRAVITY, TO_PI],
        |row| row.get(0),
    )
}

pub(crate) fn active_holds(tx: &Connection) -> rusqlite::Result<BTreeMap<String, String>> {
    tx.prepare("SELECT request, cut_id FROM runner_move_reply WHERE op=?1")?
        .query_map([FREEZE], |row| Ok((decode(row)?, row.get(1)?)))?
        .collect()
}

pub fn hold_at_source(tx: &Connection, source: &str) -> rusqlite::Result<Option<String>> {
    tx.query_row(
        "SELECT cut_id FROM runner_move_reply WHERE op=?1 AND request=?2",
        params![FREEZE, encode(&source)?],
        |row| row.get(0),
    )
    .optional()
}

pub(super) fn hold(
    tx: &Connection,
    cut: &str,
    refs: &cortexkit_role_agent_data::refs::Refs,
    source: &str,
) -> rusqlite::Result<()> {
    // The full write fence would prevent an accepted turn from finishing. Close only
    // intake here so an already accepted message can finish before the move proceeds.
    tx.execute(
        "INSERT INTO runner_move_cut VALUES (?1,?2,'none')",
        params![cut, encode(refs)?],
    )?;
    tx.execute(
        "INSERT INTO runner_move_reply VALUES (?1,?2,?3,'{}')",
        params![cut, FREEZE, encode(&source)?],
    )?;
    Ok(())
}

pub(super) fn demote(tx: &Connection, intent: &Intent) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM runner_move_freeze WHERE cut_id=?1",
        [intent.cut_id()],
    )?;
    tx.execute(
        "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![intent.cut_id(), intent.op()],
    )?;
    Ok(())
}

pub(super) fn has_staging(tx: &Connection, id: Uuid) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op IN (?2,?3,?4,?5)",
        params![
            id.simple().to_string(),
            FORWARD,
            REVERSE,
            TO_ANTIGRAVITY,
            TO_PI
        ],
        decode::<Recorded>,
    )
    .optional()
    .map(|record| {
        record.is_some_and(|record| {
            matches!(
                record.phase,
                Phase::Ready | Phase::Building | Phase::Aborting
            )
        })
    })
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Intent {
    pub id: Uuid,
    pub destination: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_name: Option<String>,
    pub folder: String,
    pub claude_project: Option<String>,
    pub project: Option<String>,
    pub agent: String,
    pub setup: super::Setup,
    /// The last message that stays in sealed files. A retry translates after this one, also
    /// when the source has sealed more since. A build that doesn't know the member would
    /// number the staged destination from 1: abort an open move with a border before rolling
    /// back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub border: Option<super::border::Border>,
    /// The harness it moves to, when the caller named a destination other than Claude Code:
    /// the destination's reference then doesn't tell it. A build that doesn't know the member
    /// takes the move for one to Claude Code: abort it before rolling back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// Set for a chat that comes from another module. A build that doesn't know the member
    /// would start the destination before its first view: abort an open move before rolling
    /// back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elsewhere: Option<Elsewhere>,
}

/// What a move whose source is another module's keeps in place of the source's own records.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Elsewhere {
    pub move_id: String,
    pub package_id: String,
    /// The module that asked for the import, and alone may go on with it.
    pub owner: subc_protocol::Principal,
    /// The chat's sealed parts, oldest first. This module's own part begins after them.
    pub parts: Vec<cortexkit_role_llm_runner::sealed::SealedPart>,
    /// The compaction provider, which alone may read the move list. `None` for a chat without
    /// one, which has no list and gets no first view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
}

impl Intent {
    pub fn cut_id(&self) -> String {
        self.id.simple().to_string()
    }
    pub fn new<'a>(
        id: Uuid,
        source: impl Into<super::Leaving<'a>>,
        direction: Direction,
        setup: super::Setup,
        session_name: Option<String>,
    ) -> Result<Self, super::Refusal> {
        let source = source.into();
        let folder = source.project_root.to_owned();
        let claude_project = if direction == Direction::ToClaude {
            let project =
                crate::runner::host::canonicalize_project_root(&folder).map_err(|_| {
                    super::unavailable("the Claude Code move project could not be resolved")
                })?;
            Some(project.into_os_string().into_string().map_err(|_| {
                super::unavailable("the Claude Code move project is not valid UTF-8")
            })?)
        } else {
            None
        };
        Ok(Self {
            id,
            destination: match &session_name {
                Some(name) => super::route_session_ref(direction.target(), name),
                None => direction.reference(id),
            },
            to: session_name
                .is_some()
                .then(|| direction.target().to_owned())
                .filter(|_| direction != Direction::ToClaude),
            session_name,
            folder,
            claude_project,
            project: source.project.map(str::to_owned),
            agent: source
                .agent
                .expect("only a hosted agent can be translated")
                .to_owned(),
            setup,
            border: None,
            elsewhere: None,
        })
    }

    pub(super) fn direction(&self) -> Direction {
        let named = self.to.as_deref().map(Direction::for_target);
        if let Some(Ok(direction)) = named {
            direction
        } else if self.destination == Direction::ToOpenCode.reference(self.id) {
            Direction::ToOpenCode
        } else if self.destination == Direction::ToAntigravity.reference(self.id) {
            Direction::ToAntigravity
        } else if self.destination == Direction::ToPi.reference(self.id) {
            Direction::ToPi
        } else {
            Direction::ToClaude
        }
    }

    pub fn native(&self) -> String {
        self.direction().native(self.id)
    }

    pub fn route_name(&self) -> String {
        self.session_name.clone().unwrap_or_else(|| self.native())
    }

    fn op(&self) -> &'static str {
        op(self.direction())
    }

    pub(in crate::runner) fn check_setup(
        &self,
        plan: &serde_json::Map<String, Value>,
        launch: Option<&crate::management::OpenModel>,
    ) -> Result<(), super::Refusal> {
        self.setup.check(plan, launch)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn answer(&self, files: &Files) -> Value {
        let mut answer = json!({"session_ref_new": self.destination, "session_id_new": self.route_name(), "move_list": files.list});
        if self.direction() == Direction::ToClaude {
            answer["file"] = json!(files.file);
            answer["native_session_id"] = json!(self.native());
        }
        answer
    }
}

/// The name a move in this direction is recorded under.
fn op(direction: Direction) -> &'static str {
    match direction {
        Direction::ToClaude => FORWARD,
        Direction::ToOpenCode => REVERSE,
        Direction::ToAntigravity => TO_ANTIGRAVITY,
        Direction::ToPi => TO_PI,
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Ready {
    pub journal: super::files::Seal,
    pub list: super::files::Seal,
    pub spool: String,
    pub cut: String,
    pub tail: super::transcript::Position,
    pub numbers: super::Numbers,
    pub tag_floor: u64,
    /// Old staged journals wrote `tag_floor` into the marker and must keep it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<u64>,
    pub import_may_have_reached_host: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_info: Option<ListInfo>,
    /// Set for a move after a border. `cut` is then the message the marker stands after, or
    /// the border's without a marker, and `checkpoint` the highest number up to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_border: Option<super::AfterBorder>,
}

impl Ready {
    pub(super) fn window_checkpoint(&self) -> u64 {
        self.checkpoint.unwrap_or(self.tag_floor)
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct ListInfo {
    pub messages: u64,
    pub bytes: u64,
}

#[derive(Deserialize, Serialize)]
pub enum Phase {
    Building,
    Ready,
    Pending,
    Committed,
    Aborting,
}

#[derive(Deserialize, Serialize)]
struct Recorded {
    intent: Intent,
    phase: Phase,
    // Keep ownership evidence after the staging links are removed.
    ready: Option<Ready>,
}

pub fn at_source(
    tx: &Connection,
    source: &str,
) -> rusqlite::Result<Option<(Intent, Phase, Option<Ready>)>> {
    tx.query_row(
        "SELECT r.reply FROM runner_move_freeze f JOIN runner_move_reply r USING(cut_id)
         WHERE f.session_ref=?1 AND r.op IN (?2,?3,?4,?5)",
        params![source, FORWARD, REVERSE, TO_ANTIGRAVITY, TO_PI],
        |row| {
            let data: Recorded = decode(row)?;
            Ok((data.intent, data.phase, data.ready))
        },
    )
    .optional()
}

pub fn committed_source(
    tx: &Connection,
    reference: &str,
) -> rusqlite::Result<Option<(Intent, Ready)>> {
    Ok(match at_source(tx, reference)? {
        Some((intent, Phase::Committed, Some(ready))) => Some((intent, ready)),
        _ => None,
    })
}

/// Whether the chat of `reference` runs in another session since a move.
pub fn is_left(tx: &Connection, reference: &str) -> rusqlite::Result<bool> {
    Ok(committed_source(tx, reference)?.is_some()
        || sealed_moves::at_source(tx, reference)?.is_some_and(|found| found.left))
}

pub(super) fn release_cut(tx: &Connection, reference: &str) -> rusqlite::Result<Option<String>> {
    if let Some((intent, _)) = committed_source(tx, reference)? {
        return Ok(Some(intent.cut_id()));
    }
    if let Some(record) =
        super::broca::at_source(tx, reference)?.filter(super::broca::Record::published)
    {
        return Ok(Some(record.cut));
    }
    // A chat that went to another module: its destination has no record here.
    Ok(sealed_moves::at_source(tx, reference)?
        .filter(|found| found.left)
        .map(|found| found.cut))
}

pub fn retiring_source<T>(
    tx: &Connection,
    reference: &str,
    work: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let cut = release_cut(tx, reference)?.ok_or(rusqlite::Error::InvalidQuery)?;
    crate::agent_data::fences::remove(tx, &cut)?;
    let result = work()?;
    crate::agent_data::fences::install(tx, &cut)?;
    Ok(result)
}

fn claude_destination(tx: &Connection, reference: &str) -> rusqlite::Result<Option<Recorded>> {
    named_destination(tx, Direction::ToClaude, reference)
}

// The route ref, not the native id, identifies a caller-named destination.
// Older builds can decode the record but cannot adopt a pending move under the new
// name. Abort that move before rolling back.
fn named_destination(
    tx: &Connection,
    direction: Direction,
    reference: &str,
) -> rusqlite::Result<Option<Recorded>> {
    tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE op=?1 AND json_extract(reply,'$.intent.destination')=?2",
        params![op(direction), reference],
        decode::<Recorded>,
    )
    .optional()
}

pub(super) fn claude_reset_has_import(tx: &Connection, reference: &str) -> rusqlite::Result<bool> {
    Ok(claude_destination(tx, reference)?.is_some()
        || crate::agent_data::receive::admission(tx, reference)?.is_some()
        || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
            [reference],
            |row| row.get::<_, bool>(0),
        )?)
}

pub(super) fn destination_held(
    tx: &Connection,
    direction: Direction,
    reference: &str,
) -> rusqlite::Result<bool> {
    let occupied = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1)
             OR EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
        [reference],
        |row| row.get::<_, bool>(0),
    )?;
    Ok(occupied || named_destination(tx, direction, reference)?.is_some())
}

pub fn admission(
    tx: &Connection,
    harness: &str,
    id: &str,
    reference: &str,
) -> rusqlite::Result<Option<(Intent, Option<Ready>)>> {
    let record = match harness {
        CLAUDE_CODE => claude_destination(tx, reference)?,
        OPENCODE2 | ANTIGRAVITY | PI => {
            let (id, direction) = match harness {
                OPENCODE2 => (id.strip_prefix("ses_"), Direction::ToOpenCode),
                PI => (Some(id), Direction::ToPi),
                _ => (Some(id), Direction::ToAntigravity),
            };
            let by_native = match id.and_then(|id| Uuid::parse_str(id).ok()) {
                Some(id) => tx
                    .query_row(
                        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                        params![id.simple().to_string(), op(direction)],
                        decode::<Recorded>,
                    )
                    .optional()?,
                None => None,
            };
            match by_native {
                Some(record) => Some(record),
                None => named_destination(tx, direction, reference)?,
            }
        }
        _ => return Ok(None),
    };
    let Some(record) = record.filter(|record| record.intent.destination == reference) else {
        return Ok(None);
    };
    // This change of harness is finished, and the chat has been on another computer since. It
    // comes back with a move that ends with the very start asked about here, so the old record
    // has no say in it.
    if matches!(record.phase, Phase::Committed)
        && crate::agent_data::receive::admission(tx, reference)?.is_some()
    {
        return Ok(None);
    }
    let cut = record.intent.cut_id();
    let held = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_reply WHERE cut_id=?1 AND op=?2)",
        params![cut, FREEZE],
        |row| row.get::<_, bool>(0),
    )?;
    // Another module's chat has no hold here. It waits for its first view all the same. Only a
    // move with sealed history can be of a chat without a compaction provider.
    let intent = &record.intent;
    let viewed = (held || intent.elsewhere.is_some())
        && (intent.border.is_none() || intent.setup.preset.is_some());
    let ready =
        if matches!(record.phase, Phase::Pending) && (!viewed || has_installed_view(tx, &cut)?) {
            record.ready
        } else {
            None
        };
    Ok(Some((record.intent, ready)))
}

pub fn seed(
    tx: &Connection,
    reference: &str,
    lineage: &str,
) -> rusqlite::Result<Option<crate::neutral::views::TranslatedSeed>> {
    Ok(seed_with_floor(tx, reference, lineage)?.map(|(seed, _)| seed))
}

pub fn seed_with_floor(
    tx: &Connection,
    reference: &str,
    lineage: &str,
) -> rusqlite::Result<Option<(crate::neutral::views::TranslatedSeed, Option<u64>)>> {
    if !lineage.starts_with("lin_move_") {
        return Ok(None);
    }
    tx.query_row(
        "SELECT json_extract(views,'$.translated_seed'), json_extract(views,'$.move_in_tag_floor') \
         FROM runner_compaction_session WHERE session_ref=?1",
        [reference],
        |row| row.get::<_, Option<String>>(0)?.map(|raw| {
            let seed = serde_json::from_str(&raw).map_err(|error| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error)))?;
            Ok((seed, crate::sqlite_integer::read_optional_u64(row, 1)?))
        }).transpose(),
    )
    .optional()
    .map(Option::flatten)
}

/// Keep the same field names and order as older builds, which compare the stored request
/// to the serialized retry as text. The border is already recorded in `Intent`.
#[derive(Serialize)]
pub(super) struct ImportKey<'a> {
    pub session_ref: &'a str,
    pub to: &'a str,
    pub model: &'a super::move_in::Model,
    pub session_name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub through_mid: Option<&'a str>,
}

pub fn begin(tx: &Connection, intent: &Intent, request: &impl Serialize) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO runner_move_reply(cut_id,op,request,reply) VALUES (?1,?2,?3,?4)",
        params![
            intent.cut_id(),
            intent.op(),
            encode(request)?,
            encode(&Recorded {
                intent: intent.clone(),
                phase: Phase::Building,
                ready: None
            })?,
        ],
    )?;
    Ok(())
}

pub(super) fn same_request(
    tx: &Connection,
    intent: &Intent,
    request: &ImportKey<'_>,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT request=?3 FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![intent.cut_id(), intent.op(), encode(request)?],
        |row| row.get(0),
    )
}

/// The move that staged a destination.
pub(super) struct Staged {
    pub source: String,
    pub intent: Intent,
    pub phase: Phase,
    pub ready: Option<Ready>,
}

/// The move that staged `reference`.
pub(super) fn at_destination(tx: &Connection, reference: &str) -> rusqlite::Result<Option<Staged>> {
    tx.query_row(
        "SELECT reply, json_extract(request,'$.session_ref') FROM runner_move_reply
         WHERE op IN (?1,?2,?3,?4) AND json_extract(reply,'$.intent.destination')=?5",
        params![FORWARD, REVERSE, TO_ANTIGRAVITY, TO_PI, reference],
        |row| {
            let data: Recorded = decode(row)?;
            Ok(Staged {
                source: row.get(1)?,
                intent: data.intent,
                phase: data.phase,
                ready: data.ready,
            })
        },
    )
    .optional()
}

/// The moves from other modules whose destinations have started.
pub(super) fn started_from_elsewhere(
    tx: &Connection,
) -> rusqlite::Result<Vec<(Intent, Option<Ready>)>> {
    let recorded = tx
        .prepare(
            "SELECT reply FROM runner_move_reply WHERE op IN (?1,?2,?3,?4)
             AND json_type(reply,'$.intent.elsewhere')='object'",
        )?
        .query_map(
            params![FORWARD, REVERSE, TO_ANTIGRAVITY, TO_PI],
            decode::<Recorded>,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(recorded
        .into_iter()
        .filter(|recorded| matches!(recorded.phase, Phase::Committed))
        .map(|recorded| (recorded.intent, recorded.ready))
        .collect())
}

/// The Pi sessions that moves have staged and no start has committed.
pub(super) fn staged_pi(tx: &Connection) -> rusqlite::Result<Vec<String>> {
    let staged = tx
        .prepare("SELECT reply FROM runner_move_reply WHERE op=?1")?
        .query_map([TO_PI], decode::<Recorded>)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(staged
        .into_iter()
        .filter(|staged| matches!(staged.phase, Phase::Pending))
        .map(|staged| staged.intent.destination)
        .collect())
}

pub(super) fn installed_view(tx: &Connection, cut: &str) -> rusqlite::Result<Option<Value>> {
    tx.query_row(
        "SELECT request FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![cut, INSTALL_VIEW],
        decode,
    )
    .optional()
}

pub(super) fn has_installed_view(tx: &Connection, cut: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_reply WHERE cut_id=?1 AND op=?2)",
        params![cut, INSTALL_VIEW],
        |row| row.get(0),
    )
}

pub(super) fn install_view(tx: &Connection, cut: &str, receipt: &Value) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO runner_move_reply VALUES (?1,?2,?3,'{}')",
        params![cut, INSTALL_VIEW, encode(receipt)?],
    )?;
    Ok(())
}

pub fn stage(
    tx: &Connection,
    intent: &Intent,
    phase: Phase,
    ready: Option<Ready>,
) -> rusqlite::Result<()> {
    if tx.execute(
        "UPDATE runner_move_reply SET reply=?3 WHERE cut_id=?1 AND op=?2",
        params![
            intent.cut_id(),
            intent.op(),
            encode(&Recorded {
                intent: intent.clone(),
                phase,
                ready
            })?,
        ],
    )? != 1
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

/// A durable point of no return, in the same commit that makes the imported history a
/// live runner session. Later expiry of the new head does not reopen the switch.
pub fn commit(tx: &Transaction<'_>, intent: &Intent) -> rusqlite::Result<Option<String>> {
    let record: Recorded = tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![intent.cut_id(), intent.op()],
        decode,
    )?;
    if !matches!(record.phase, Phase::Pending) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    unclaim_open_code_tail(tx, intent, record.ready.as_ref())?;
    stage(tx, intent, Phase::Committed, record.ready)?;
    super::left::mark(tx, intent)
}

pub fn unclaim_open_code_tail(
    tx: &Connection,
    intent: &Intent,
    ready: Option<&Ready>,
) -> rusqlite::Result<()> {
    if matches!(
        intent.direction(),
        Direction::ToOpenCode | Direction::ToAntigravity | Direction::ToPi
    ) {
        // The snapshot includes the newest message id to validate its saved part numbers.
        // OpenCode's driver and the intakes of Antigravity and Pi read on from the newest
        // indexed message. Remove it at host start so intake takes in the full history.
        let tail = &ready.ok_or(rusqlite::Error::InvalidQuery)?.tail;
        let removed = tx.execute(
            "DELETE FROM harness_runner_message_index WHERE session_ref=?1 AND mid=?2 AND ordinal=?3",
            params![intent.destination, tail.mid, crate::sqlite_integer::sql_i64(tail.ordinal)?],
        )?;
        if removed != 1 {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    Ok(())
}

pub(super) fn encode(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

pub(super) fn decode<T: DeserializeOwned>(row: &rusqlite::Row<'_>) -> rusqlite::Result<T> {
    serde_json::from_str(row.get_ref(0)?.as_str()?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}
