use super::*;
use crate::{
    neutral::views::{Marker, Moved, TranslatedSeed, Views},
    runner::{harness_move::AfterBorder, store::moved_messages::MovedMessage},
    sqlite_integer::sql_i64,
};

pub struct Translation<'a> {
    pub destination: &'a str,
    pub harness: &'a str,
    pub session: &'a str,
    pub lineage: &'a str,
    pub last_activity: u64,
    pub moved: Moved,
    pub move_in_tag_floor: Option<u64>,
    pub newest: &'a str,
    pub ordinal: u64,
    pub numbers: crate::runner::store::message_numbers::Numbers,
    /// Set when the messages moved in use: those after a border, or all of them when it has
    /// the number 0.
    pub border: Option<AfterBorder>,
    /// What stands beside the moved messages, for a move after a border.
    pub messages: &'a [MovedMessage],
    /// The run of each moved message, by the message's id here, for a move without a border.
    /// The runs ended where the messages come from, and their records stay there.
    pub runs: &'a [(String, String)],
}

/// Stage the destination's empty line and immutable move seed, in the same pending
/// snapshot format used by a cross-computer move. Normal destination intake indexes
/// the imported history; no source index digests travel with it.
pub fn stage_translation(tx: &Transaction<'_>, seed: Translation<'_>) -> Result<(), Error> {
    let mut session = serde_json::json!({
        "harness": seed.harness,
        "session": seed.session,
        "lineage": seed.lineage,
        "lineage_no": 1,
        "last_activity": seed.last_activity,
    });
    if let Some(after) = crate::runner::store::own_signs::moved_signs(tx)? {
        session["signs_after"] = after.into();
    }
    let mut snapshot = Snapshot {
        version: TRANSLATED_SEED_VERSION,
        session_ref: seed.destination.into(),
        session: serde_json::from_value(session)?,
        tables: BTreeMap::new(),
        source: None,
        landed_rides: Vec::new(),
        sealed_history: None,
    };
    tx.execute_batch("SAVEPOINT translated_runner_seed")?;
    let staged = seed_tables(tx, &mut snapshot, seed);
    tx.execute_batch("ROLLBACK TO translated_runner_seed; RELEASE translated_runner_seed")?;
    staged?;
    apply(tx, &serde_json::to_vec(&snapshot)?)
}

/// Stage an empty runner line for an imported chat. The runner holds none of its history
/// yet: the host's message intake indexes the installed messages the way it indexes any
/// chat's new messages, when the host first reports them.
pub fn stage_import(
    tx: &Transaction<'_>,
    destination: &str,
    harness: &str,
    session: &str,
    last_activity: u64,
) -> Result<(), Error> {
    let lineage = format!("lin_move_{}", uuid::Uuid::new_v4().simple());
    let mut snapshot = Snapshot {
        version: VERSION,
        session_ref: destination.into(),
        session: serde_json::from_value(serde_json::json!({
            "harness": harness,
            "session": session,
            "lineage": lineage,
            "lineage_no": 1,
            "last_activity": last_activity,
        }))?,
        tables: BTreeMap::new(),
        source: None,
        landed_rides: Vec::new(),
        sealed_history: None,
    };
    // Let SQLite supply the row defaults, without publishing any runner rows yet.
    tx.execute_batch("SAVEPOINT runner_import_seed")?;
    let staged = (|| -> Result<(), Error> {
        tx.execute(
            "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,?2,1)",
            params![destination, lineage],
        )?;
        tx.execute(
            "INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,?2,1)",
            params![destination, lineage],
        )?;
        tx.execute("INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES (?1,?2,?3,?4)", params![destination,
            serde_json::to_string(&Views::default())?,
            serde_json::to_string(&crate::neutral::notices::Outbox::default())?,
            serde_json::to_string(&crate::neutral::store::SetupState::default())?,
        ])?;
        for table in [
            "harness_runner_lineage",
            "harness_runner_window",
            "runner_compaction_session",
        ] {
            snapshot
                .tables
                .insert(table.into(), rows::read(tx, destination, table)?);
        }
        Ok(())
    })();
    tx.execute_batch("ROLLBACK TO runner_import_seed; RELEASE runner_import_seed")?;
    staged?;
    apply(tx, &serde_json::to_vec(&snapshot)?)
}

pub fn stage_moved_view(
    tx: &Transaction<'_>,
    destination: &str,
    waiting: crate::moved_view::Waiting,
) -> Result<(), Error> {
    let bytes = tx
        .query_row(
            "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
            [destination],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()?
        .ok_or_else(|| invalid("the translation has no pending import"))?;
    let mut snapshot = decode(&bytes)?;
    let imported = snapshot.version == VERSION
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM thalamus_import_installed WHERE session_ref_new=?1)",
            [destination],
            |row| row.get::<_, bool>(0),
        )?;
    if snapshot.session_ref != destination
        || (snapshot.version != TRANSLATED_SEED_VERSION && !imported)
    {
        return Err(invalid(
            "the pending import does not belong to this translation",
        ));
    }
    let table = snapshot
        .tables
        .get_mut("runner_compaction_session")
        .ok_or_else(|| invalid("the translation has no view record"))?;
    let i = table
        .columns
        .iter()
        .position(|column| column == "views")
        .ok_or_else(|| invalid("the translation has no views column"))?;
    let cell = table
        .rows
        .first_mut()
        .and_then(|row| row.get_mut(i))
        .ok_or_else(|| invalid("the translation has no views column value"))?;
    let mut views: Views = serde_json::from_str(
        cell.text()
            .ok_or_else(|| invalid("invalid translation views"))?,
    )?;
    views.waiting_moved_view = Some(waiting);
    *cell = rows::Cell::Text(serde_json::to_string(&views)?);
    tx.execute(
        "UPDATE harness_runner_pending_import SET snapshot=?2 WHERE session_ref=?1",
        params![destination, serde_json::to_vec(&snapshot)?],
    )?;
    Ok(())
}

fn seed_tables(
    tx: &Transaction<'_>,
    snapshot: &mut Snapshot,
    seed: Translation<'_>,
) -> Result<(), Error> {
    let out = seed.destination;
    let first = sql_i64(
        seed.border
            .as_ref()
            .map_or(1, |after| after.border.ordinal + 1),
    )?;
    tx.execute(
        "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,?2,?3)",
        params![out, seed.lineage, first],
    )?;
    tx.execute(
        "INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,?2,?3)",
        params![out, seed.lineage, first],
    )?;
    let translated = TranslatedSeed {
        cut: seed.moved.through.clone(),
        tail_mid: seed.newest.into(),
        tail_ordinal: seed.ordinal,
        numbers: seed.numbers,
        // The stored seed's floor belongs to the window, not the move-in reply.
        tag_floor: seed
            .border
            .as_ref()
            .map_or(seed.moved.checkpoint, |after| after.resumes_above),
    };
    let mut views = match seed.border {
        None => Views::seeded_move(seed.moved),
        // Nothing of the chat was closed, so it is whole here, like a chat that never moved.
        Some(after) if after.border.ordinal == 0 => Views::default(),
        Some(after) => Views {
            marker: after.marker.map(|id| Marker {
                version: 0,
                through: seed.moved.through,
                id,
                checkpoint: seed.moved.checkpoint,
                asked_at_ms: 0,
                written: true,
            }),
            // Its messages are numbered on from the ones the sealed files hold.
            import_tag_floor: Some(after.border.tag_checkpoint),
            border: Some(after.border),
            ..Views::default()
        },
    };
    views.translated_seed = Some(translated);
    views.move_in_tag_floor = seed.move_in_tag_floor;
    tx.execute("INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES (?1,?2,?3,?4)", params![out,
        serde_json::to_string(&views)?,
        serde_json::to_string(&crate::neutral::notices::Outbox::default())?,
        serde_json::to_string(&crate::neutral::store::SetupState::default())?,
    ])?;
    let ordinal = sql_i64(seed.ordinal)?;
    for message in seed.messages {
        message.insert(tx, out)?;
    }
    let newest = (seed.messages.iter()).find(|message| message.mid == seed.newest);
    let written_at = newest.map_or(seed.last_activity, |message| message.written_at);
    tx.execute("INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,?4)", params![out, seed.newest, ordinal, sql_i64(written_at)?])?;
    let (low, high) = seed
        .numbers
        .map(|(l, h)| Ok::<_, rusqlite::Error>((Some(sql_i64(l)?), Some(sql_i64(h)?))))
        .transpose()?
        .unwrap_or((None, None));
    tx.execute("INSERT INTO harness_runner_message_numbers(session_ref,ordinal,mid,low,high) VALUES (?1,?2,?3,?4,?5)", params![out, ordinal, seed.newest, low, high])?;
    for table in [
        "harness_runner_lineage",
        "harness_runner_window",
        "runner_compaction_session",
        "harness_runner_message_index",
        "harness_runner_message_numbers",
        "harness_runner_moved_message",
    ] {
        let data = rows::read(tx, out, table)?;
        // A move without a border has none, and its seed stays as it always was.
        if !data.rows.is_empty() {
            snapshot.tables.insert(table.into(), data);
        }
    }
    if !seed.runs.is_empty() {
        // Not written and read back like the rows above: the store refuses such a row while its
        // run has no record here. The start of the session puts them past that fence
        // (`take_pending`), and until then an abort drops them with the rest of the seed.
        let text = |text: &String| rows::Cell::Text(text.clone());
        let owners = rows::Table {
            columns: vec!["mid".into(), "run_id".into(), "delivered_as".into()],
            rows: (seed.runs.iter())
                .map(|(mid, run)| vec![text(mid), text(run), rows::Cell::Null])
                .collect(),
        };
        snapshot
            .tables
            .insert("harness_runner_mid_owner".into(), owners);
    }
    Ok(())
}
