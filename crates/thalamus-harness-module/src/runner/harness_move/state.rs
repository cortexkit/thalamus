//! Durable switch state on the existing agent-move cut and reply tables.

use super::{Direction, Files, Translate, Value, TRANSLATE};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

// Older builds look up only forward moves and assume their output is a Claude Code journal.
const REVERSE: &str = "harness_move.translate.opencode2";

#[derive(Clone, Deserialize, Serialize)]
pub(in crate::runner) struct Intent {
    pub id: Uuid,
    pub destination: String,
    pub folder: String,
    pub project: Option<String>,
    pub agent: String,
    pub(super) setup: super::Setup,
}

impl Intent {
    pub(super) fn cut_id(&self) -> String {
        self.id.simple().to_string()
    }
    pub(super) fn new(
        source: &crate::runner::SessionRecord,
        direction: Direction,
        setup: super::Setup,
    ) -> Self {
        let id = Uuid::new_v4();
        Self {
            id,
            destination: direction.reference(id),
            folder: source.launch.project_root.clone(),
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
        }
    }

    pub(super) fn direction(&self) -> Direction {
        if self.destination == Direction::ToOpenCode.reference(self.id) {
            Direction::ToOpenCode
        } else {
            Direction::ToClaude
        }
    }

    pub(super) fn native(&self) -> String {
        self.direction().native(self.id)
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
        let mut answer = json!({"session_ref_new": self.destination, "session_id_new": self.native(), "move_list": files.list});
        if self.direction() == Direction::ToClaude {
            answer["file"] = json!(files.file);
        }
        answer
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Ready {
    pub journal: String,
    pub list: String,
    pub cut: String,
    pub tail: super::transcript::Position,
    pub numbers: super::Numbers,
    pub tag_floor: u64,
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

pub(in crate::runner) fn admission(
    tx: &Connection,
    id: &str,
    reference: &str,
) -> rusqlite::Result<Option<(Intent, bool)>> {
    let (id, op) = match id.strip_prefix("ses_") {
        Some(id) => (id, REVERSE),
        None => (id, TRANSLATE),
    };
    let Ok(id) = Uuid::parse_str(id) else {
        return Ok(None);
    };
    tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![id.simple().to_string(), op],
        decode::<Recorded>,
    )
    .optional()
    .map(|record| {
        record
            .filter(|record| record.intent.destination == reference)
            .map(|record| (record.intent, matches!(record.phase, Phase::Pending)))
    })
}

pub(in crate::runner) fn seed(
    tx: &Connection,
    lineage: &str,
) -> rusqlite::Result<Option<(super::transcript::Position, super::Numbers, u64)>> {
    ready(tx, lineage)
        .map(|record| record.map(|ready| (ready.tail, ready.numbers, ready.tag_floor)))
}

pub(super) fn cut(tx: &Connection, lineage: &str) -> rusqlite::Result<Option<String>> {
    ready(tx, lineage).map(|record| record.map(|ready| ready.cut))
}

fn ready(tx: &Connection, lineage: &str) -> rusqlite::Result<Option<Ready>> {
    let Some(id) = lineage
        .strip_prefix("lin_move_")
        .and_then(|id| Uuid::parse_str(id).ok())
    else {
        return Ok(None);
    };
    tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op IN (?2,?3)",
        params![id.simple().to_string(), TRANSLATE, REVERSE],
        decode::<Recorded>,
    )
    .optional()
    .map(|record| record.and_then(|record| record.ready))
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

fn encode(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn decode<T: DeserializeOwned>(row: &rusqlite::Row<'_>) -> rusqlite::Result<T> {
    serde_json::from_str(row.get_ref(0)?.as_str()?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}
