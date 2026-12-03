use super::{rows::Cell, *};
use crate::{
    neutral::views::{Moved, Views},
    sqlite_integer::sql_i64,
};

pub(crate) struct Translation<'a> {
    pub source: &'a str,
    pub destination: &'a str,
    pub harness: &'a str,
    pub session: &'a str,
    pub lineage: &'a str,
    pub last_activity: u64,
    pub moved: Moved,
    pub newest: &'a str,
    pub ordinal: u64,
    pub numbers: crate::runner::store::message_numbers::Numbers,
    pub message_ids: &'a BTreeMap<String, String>,
}

/// Stage the destination's empty line and immutable move seed, in the same pending
/// snapshot format used by a cross-computer move. Normal destination intake indexes
/// the imported history; no source index digests travel with it.
pub(crate) fn stage_translation(tx: &Transaction<'_>, seed: Translation<'_>) -> Result<(), Error> {
    let mut snapshot = Snapshot {
        version: VERSION,
        session_ref: seed.source.into(),
        session: serde_json::from_value(serde_json::json!({
            "harness": seed.harness,
            "session": seed.session,
            "lineage": seed.lineage,
            "lineage_no": 1,
            "last_activity": seed.last_activity,
        }))?,
        tables: BTreeMap::new(),
        source: None,
    };
    // Include facts imported by earlier moves as well as facts from local sends.
    let table = "harness_runner_imported_display";
    snapshot
        .tables
        .insert(table.into(), rows::read(tx, seed.source, table)?);
    display::collect(tx, &mut snapshot)?;
    if let Some(data) = snapshot.tables.get_mut(table) {
        let mut mapped = BTreeMap::<(String, String), Vec<Cell>>::new();
        for mut row in std::mem::take(&mut data.rows) {
            let [Cell::Text(kind), Cell::Text(mid), Cell::Text(facts)] = row.as_mut_slice() else {
                continue;
            };
            if matches!(kind.as_str(), "message" | "cut_calls") {
                let Some(destination) = seed.message_ids.get(mid) else {
                    continue;
                };
                *mid = destination.clone();
            }
            let key = (kind.clone(), mid.clone());
            if let Some(prior) = mapped.get_mut(&key) {
                if let Cell::Text(prior) = &mut prior[2] {
                    let mut joined: Vec<Value> = serde_json::from_str(prior)?;
                    joined.extend(serde_json::from_str::<Vec<Value>>(facts)?);
                    *prior = serde_json::to_string(&joined)?;
                }
            } else {
                mapped.insert(key, row);
            }
        }
        data.rows = mapped.into_values().collect();
    }
    snapshot.session_ref = seed.destination.into();
    tx.execute_batch("SAVEPOINT translated_runner_seed")?;
    let staged = seed_tables(tx, &mut snapshot, seed);
    tx.execute_batch("ROLLBACK TO translated_runner_seed; RELEASE translated_runner_seed")?;
    staged?;
    apply(tx, &serde_json::to_vec(&snapshot)?)
}

fn seed_tables(
    tx: &Transaction<'_>,
    snapshot: &mut Snapshot,
    seed: Translation<'_>,
) -> Result<(), Error> {
    let out = seed.destination;
    tx.execute(
        "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,?2,1)",
        params![out, seed.lineage],
    )?;
    tx.execute(
        "INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,?2,1)",
        params![out, seed.lineage],
    )?;
    let views = Views::seeded_move(seed.moved);
    tx.execute("INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES (?1,?2,?3,?4)", params![out,
        serde_json::to_string(&views)?,
        serde_json::to_string(&crate::neutral::notices::Outbox::default())?,
        serde_json::to_string(&crate::neutral::store::SetupState::default())?,
    ])?;
    let ordinal = sql_i64(seed.ordinal)?;
    tx.execute("INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,?4)", params![out, seed.newest, ordinal, sql_i64(seed.last_activity)?])?;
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
    ] {
        snapshot
            .tables
            .insert(table.into(), rows::read(tx, out, table)?);
    }
    Ok(())
}
