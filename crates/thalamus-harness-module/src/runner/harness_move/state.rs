//! Durable switch state on the existing agent-move cut and reply tables.

use super::{
    Direction, Files, Translate, Value, CLAUDE_CODE, FREEZE, INSTALL_VIEW, OPENCODE2, TRANSLATE,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use uuid::Uuid;

// Older builds look up only forward moves and assume their output is a Claude Code journal.
const REVERSE: &str = "harness_move.translate.opencode2";

pub(crate) fn owns_cut(tx: &Connection, cut_id: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_reply WHERE cut_id=?1 AND op IN (?2,?3,?4))",
        params![cut_id, TRANSLATE, REVERSE, FREEZE],
        |row| row.get(0),
    )
}

pub(crate) fn active_holds(tx: &Connection) -> rusqlite::Result<BTreeMap<String, String>> {
    tx.prepare("SELECT request, cut_id FROM runner_move_reply WHERE op=?1")?
        .query_map([FREEZE], |row| Ok((decode(row)?, row.get(1)?)))?
        .collect()
}

pub(super) fn hold_at_source(tx: &Connection, source: &str) -> rusqlite::Result<Option<String>> {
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
    // The full write fence would prevent an accepted turn from finishing. Record
    // only intake closure until translate can take an idle cut.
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
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op IN (?2,?3)",
        params![id.simple().to_string(), TRANSLATE, REVERSE],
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
pub(in crate::runner) struct Intent {
    pub id: Uuid,
    pub destination: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) session_name: Option<String>,
    pub folder: String,
    pub claude_project: Option<String>,
    pub project: Option<String>,
    pub agent: String,
    pub(super) setup: super::Setup,
}

impl Intent {
    pub(super) fn cut_id(&self) -> String {
        self.id.simple().to_string()
    }
    pub(super) fn new(
        id: Uuid,
        source: &crate::runner::SessionRecord,
        direction: Direction,
        setup: super::Setup,
        session_name: Option<String>,
    ) -> Result<Self, super::Refusal> {
        let folder = source.project_root.clone();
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
            session_name,
            folder,
            claude_project,
            project: source
                .launch
                .scope
                .as_ref()
                .and_then(|scope| scope.project_id.clone()),
            agent: source
                .launch
                .agent
                .clone()
                .expect("only a hosted agent can be translated"),
            setup,
        })
    }

    pub(super) fn direction(&self) -> Direction {
        if self.destination == Direction::ToOpenCode.reference(self.id) {
            Direction::ToOpenCode
        } else {
            Direction::ToClaude
        }
    }

    pub(in crate::runner) fn native(&self) -> String {
        self.direction().native(self.id)
    }

    pub(super) fn route_name(&self) -> String {
        self.session_name.clone().unwrap_or_else(|| self.native())
    }

    pub(super) fn name_mismatch(&self, requested: Option<&str>) -> Option<super::Refusal> {
        requested
            .filter(|name| *name != self.route_name())
            .map(|_| {
                super::invalid_session_name("retry the translation with the recorded session_name")
            })
    }

    fn op(&self) -> &'static str {
        match self.direction() {
            Direction::ToClaude => TRANSLATE,
            Direction::ToOpenCode => REVERSE,
        }
    }

    pub(in crate::runner) fn check_setup(
        &self,
        plan: &serde_json::Map<String, Value>,
        launch: Option<&crate::management::OpenModel>,
    ) -> Result<(), super::Refusal> {
        self.setup.check(plan, launch)
    }

    pub(super) fn answer(&self, files: &Files) -> Value {
        let mut answer = json!({"session_ref_new": self.destination, "session_id_new": self.route_name(), "move_list": files.list});
        if self.direction() == Direction::ToClaude {
            answer["file"] = json!(files.file);
            answer["native_session_id"] = json!(self.native());
        }
        answer
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(in crate::runner) struct Ready {
    pub(super) journal: super::files::Seal,
    pub(super) list: super::files::Seal,
    pub(super) spool: String,
    pub(super) cut: String,
    pub(super) tail: super::transcript::Position,
    pub(super) numbers: super::Numbers,
    pub(super) tag_floor: u64,
    /// Old staged journals wrote `tag_floor` into the marker and must keep it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) checkpoint: Option<u64>,
    pub(super) import_may_have_reached_host: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) list_info: Option<ListInfo>,
}

impl Ready {
    pub(super) fn window_checkpoint(&self) -> u64 {
        self.checkpoint.unwrap_or(self.tag_floor)
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct ListInfo {
    pub messages: u64,
    pub bytes: u64,
}

#[derive(Deserialize, Serialize)]
pub(super) enum Phase {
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

pub(super) fn at_source(
    tx: &Connection,
    source: &str,
) -> rusqlite::Result<Option<(Intent, Phase, Option<Ready>)>> {
    tx.query_row(
        "SELECT r.reply FROM runner_move_freeze f JOIN runner_move_reply r USING(cut_id)
         WHERE f.session_ref=?1 AND r.op IN (?2,?3)",
        params![source, TRANSLATE, REVERSE],
        |row| {
            let data: Recorded = decode(row)?;
            Ok((data.intent, data.phase, data.ready))
        },
    )
    .optional()
}

pub(in crate::runner) fn committed_source(
    tx: &Connection,
    reference: &str,
) -> rusqlite::Result<Option<(Intent, Ready)>> {
    Ok(match at_source(tx, reference)? {
        Some((intent, Phase::Committed, Some(ready))) => Some((intent, ready)),
        _ => None,
    })
}

pub(super) fn release_cut(tx: &Connection, reference: &str) -> rusqlite::Result<Option<String>> {
    if let Some((intent, _)) = committed_source(tx, reference)? {
        return Ok(Some(intent.cut_id()));
    }
    Ok(super::broca::at_source(tx, reference)?
        .filter(super::broca::Record::published)
        .map(|record| record.cut))
}

pub(in crate::runner) fn retiring_source<T>(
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

// The route ref, not the native UUID, identifies a caller-named Claude destination.
// Older builds can decode the record but cannot adopt a pending move under the new
// name. Abort that move before rolling back.
fn claude_destination(tx: &Connection, reference: &str) -> rusqlite::Result<Option<Recorded>> {
    tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE op=?1 AND json_extract(reply,'$.intent.destination')=?2",
        params![TRANSLATE, reference],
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
    Ok(occupied
        || (direction == Direction::ToClaude && claude_destination(tx, reference)?.is_some()))
}

pub(in crate::runner) fn admission(
    tx: &Connection,
    harness: &str,
    id: &str,
    reference: &str,
) -> rusqlite::Result<Option<(Intent, Option<Ready>)>> {
    let record = match harness {
        CLAUDE_CODE => claude_destination(tx, reference)?,
        OPENCODE2 => {
            let Some(id) = id
                .strip_prefix("ses_")
                .and_then(|id| Uuid::parse_str(id).ok())
            else {
                return Ok(None);
            };
            tx.query_row(
                "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                params![id.simple().to_string(), REVERSE],
                decode::<Recorded>,
            )
            .optional()?
        }
        _ => return Ok(None),
    };
    let Some(record) = record.filter(|record| record.intent.destination == reference) else {
        return Ok(None);
    };
    let cut = record.intent.cut_id();
    let held = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_reply WHERE cut_id=?1 AND op=?2)",
        params![cut, FREEZE],
        |row| row.get::<_, bool>(0),
    )?;
    let ready =
        if matches!(record.phase, Phase::Pending) && (!held || has_installed_view(tx, &cut)?) {
            record.ready
        } else {
            None
        };
    Ok(Some((record.intent, ready)))
}

pub(in crate::runner) fn seed(
    tx: &Connection,
    reference: &str,
    lineage: &str,
) -> rusqlite::Result<Option<crate::neutral::views::TranslatedSeed>> {
    Ok(seed_with_floor(tx, reference, lineage)?.map(|(seed, _)| seed))
}

pub(in crate::runner) fn seed_with_floor(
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

pub(super) fn begin(tx: &Connection, intent: &Intent, request: &Translate) -> rusqlite::Result<()> {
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
    request: &Translate,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT request=?3 FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![intent.cut_id(), intent.op(), encode(request)?],
        |row| row.get(0),
    )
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

pub(super) fn stage(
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
pub(in crate::runner) fn commit(tx: &Connection, intent: &Intent) -> rusqlite::Result<()> {
    let record: Recorded = tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![intent.cut_id(), intent.op()],
        decode,
    )?;
    if !matches!(record.phase, Phase::Pending) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    unclaim_open_code_tail(tx, intent, record.ready.as_ref())?;
    stage(tx, intent, Phase::Committed, record.ready)
}

pub(super) fn unclaim_open_code_tail(
    tx: &Connection,
    intent: &Intent,
    ready: Option<&Ready>,
) -> rusqlite::Result<()> {
    if intent.direction() == Direction::ToOpenCode {
        // The snapshot includes the newest message id to validate its saved part
        // numbers. OpenCode's driver stops scanning at the first indexed message.
        // Remove the newest id at host start so the driver takes in the full history.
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
