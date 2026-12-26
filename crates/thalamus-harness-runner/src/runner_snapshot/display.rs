use super::{
    rows::{Cell, Table},
    *,
};
use crate::runner::{
    reply_method::{self, Recorded, ReplyMethod},
    store::{
        kept_calls::{self, KeptCall},
        records::{SendFacts, CHANGED_BY},
    },
    turn_end_stamp::{self, RunStamp, TurnEndStamp},
};
use cortexkit_role_llm_runner::{message_marks::MessageMarks, rich_ui::RichUiStamp};

const TABLE: &str = "harness_runner_imported_display";
pub(crate) const FACT_BYTES: usize = 4 * 1024 * 1024;
const DELIVERIES: &str = "SELECT COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')),
        json_extract(s.record,'$.client_message_id'), json_extract(s.record,'$.marks'),
        json_extract(s.record,'$.send_id'), json_extract(d.receipt,'$.request.text'),
        json_extract(s.record,'$.delivered.as'), json_extract(d.receipt,'$.request.text_sha256'),
        json_extract(s.record,'$.changed_by'),json_extract(d.receipt,'$.host_metadata.message_id'),
        json_extract(s.record,'$.ordered.template'), COALESCE(json_extract(s.record,'$.notice_maps'),0)
    FROM harness_runner_send s JOIN harness_delivery d ON d.id=json_extract(s.record,'$.delivery_id')
    WHERE s.session_ref=?1 AND json_type(d.receipt,'$.host_metadata.message_id')='text'";

/// [`DELIVERIES`] for message `?2`, found from the delivery that wrote it: the other order
/// walks every send of the session. `+d.id` lets SQLite match the send index's expression.
const DELIVERIES_OF: &str = "SELECT COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')),
        json_extract(s.record,'$.client_message_id'), json_extract(s.record,'$.marks'),
        json_extract(s.record,'$.send_id'), json_extract(d.receipt,'$.request.text'),
        json_extract(s.record,'$.delivered.as'), json_extract(d.receipt,'$.request.text_sha256'),
        json_extract(s.record,'$.changed_by'),json_extract(d.receipt,'$.host_metadata.message_id'),
        json_extract(s.record,'$.ordered.template'), COALESCE(json_extract(s.record,'$.notice_maps'),0)
    FROM harness_delivery d INDEXED BY harness_delivery_message
    CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery
    WHERE json_extract(d.receipt,'$.host_metadata.message_id')=?2
      AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id ORDER BY d.rowid";

fn delivery(row: &rusqlite::Row<'_>) -> rusqlite::Result<Delivery> {
    let facts = SendFacts::from_delivery(row)?;
    Ok(Delivery {
        send_id: facts.send_id,
        sender: facts.sender,
        client_message_id: facts.client_message_id,
        marks: facts.marks,
        text_sha256: facts.text_sha256.or_else(|| {
            facts
                .text
                .as_deref()
                .map(thalamus_harness::ledger::delivery_text_sha256)
        }),
        delivered_as: facts.delivered_as,
        template: row.get(9)?,
        notice_maps: row.get(10)?,
        changed_by: facts.changed_by,
    })
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Delivery {
    pub sender: Option<String>,
    pub send_id: Option<String>,
    pub client_message_id: Option<String>,
    pub marks: MessageMarks,
    pub text_sha256: Option<String>,
    pub delivered_as: Option<String>,
    pub template: Option<String>,
    pub notice_maps: bool,
    /// The modules that replaced text of the message. Never stored with the others: a build
    /// from before it would refuse the whole row. See [`Self::stored`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_by: Vec<String>,
}

impl Delivery {
    /// The two display facts that say what `deliveries`, the sends of one message, tell a
    /// reader: the sends, and the modules that changed the message, if any did.
    pub(crate) fn stored(mut deliveries: Vec<Self>) -> (Vec<Self>, Vec<String>) {
        let mut changed_by: Vec<String> = Vec::new();
        for delivery in &mut deliveries {
            for module in std::mem::take(&mut delivery.changed_by) {
                if !changed_by.contains(&module) {
                    changed_by.push(module);
                }
            }
        }
        (deliveries, changed_by)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CutCall {
    pub run: String,
    pub call: String,
    pub cause: String,
}

pub(super) fn collect(
    tx: &Transaction<'_>,
    snapshot: &mut Snapshot,
    turn_end_stamps: bool,
) -> Result<(), Error> {
    let mut messages: BTreeMap<String, Vec<Delivery>> = BTreeMap::new();
    if matches!(
        snapshot_treatment("harness_runner_send"),
        Some(SnapshotTreatment::Display)
    ) {
        let mut query = tx.prepare(&format!("{DELIVERIES} ORDER BY d.rowid"))?;
        let mut rows = query.query([&snapshot.session_ref])?;
        while let Some(row) = rows.next()? {
            messages
                .entry(row.get(8)?)
                .or_default()
                .push(delivery(row)?);
        }
    }
    let mut facts = BTreeMap::new();
    let reply_method_enabled = snapshot.session["harness"]
        .as_str()
        .is_some_and(reply_method::enabled);
    if let Some(previous) = snapshot.tables.remove(TABLE) {
        for row in previous.rows {
            if let [Cell::Text(kind), Cell::Text(id), Cell::Text(value)] = row.as_slice() {
                if kind == "turn_end_word" && (!turn_end_stamps || decode_stamp(value).is_none()) {
                    continue;
                }
                if kind == "reply_method"
                    && (!reply_method_enabled
                        || reply_method::known(&serde_json::from_str::<String>(value)?).is_none())
                {
                    continue;
                }
                facts.insert((kind.clone(), id.clone()), value.clone());
            }
        }
    }
    for (mid, deliveries) in messages {
        let (deliveries, changed_by) = Delivery::stored(deliveries);
        if !changed_by.is_empty() {
            let changed_by = serde_json::to_string(&changed_by)?;
            facts.insert((CHANGED_BY.into(), mid.clone()), changed_by);
        }
        facts.insert(("message".into(), mid), serde_json::to_string(&deliveries)?);
    }
    if matches!(
        snapshot_treatment("harness_runner_call"),
        Some(SnapshotTreatment::Display)
    ) {
        let mut query = tx.prepare(
            "SELECT native_mid,run_id,tool_call_id,json_extract(record,'$.cut_cause')
               FROM harness_runner_call WHERE session_ref=?1 AND json_type(record,'$.cut_cause')='text'
              ORDER BY native_mid,run_id,slot",
        )?;
        let mut rows = query.query([&snapshot.session_ref])?;
        let mut calls: BTreeMap<String, Vec<CutCall>> = BTreeMap::new();
        while let Some(row) = rows.next()? {
            calls.entry(row.get(0)?).or_default().push(CutCall {
                run: row.get(1)?,
                call: row.get(2)?,
                cause: row.get(3)?,
            });
        }
        for (mid, calls) in calls {
            facts.insert(("cut_calls".into(), mid), serde_json::to_string(&calls)?);
        }
    }
    if matches!(
        snapshot_treatment("harness_runner_run"),
        Some(SnapshotTreatment::Display)
    ) {
        let mut query = tx.prepare(
            "SELECT run_id,json_extract(record,'$.rich_ui') FROM harness_runner_run
              WHERE session_ref=?1 AND json_type(record,'$.rich_ui')='object'",
        )?;
        let mut rows = query.query([&snapshot.session_ref])?;
        while let Some(row) = rows.next()? {
            facts.insert(("rich_ui".into(), row.get(0)?), row.get(1)?);
        }
    }
    if reply_method_enabled {
        visit_local_reply_methods(tx, &snapshot.session_ref, |mid, method| {
            facts.insert(("reply_method".into(), mid.into()), encode_method(method)?);
            Ok(())
        })?;
    }
    if turn_end_stamps {
        visit_turn_end_words(tx, &snapshot.session_ref, |mid, word| {
            facts.insert(("turn_end_word".into(), mid.into()), encode_stamp(word)?);
            Ok(())
        })?;
    }
    if !facts.is_empty() {
        snapshot.tables.insert(
            TABLE.into(),
            Table {
                columns: vec!["kind".into(), "id".into(), "facts".into()],
                rows: facts
                    .into_iter()
                    .map(|((kind, id), facts)| {
                        vec![Cell::Text(kind), Cell::Text(id), Cell::Text(facts)]
                    })
                    .collect(),
            },
        );
    }
    Ok(())
}

/// Visit one source display record at a time for cross-harness remapping. The first
/// local value for a source key replaces its previously imported values. The calls that an
/// earlier change brought aren't among them: a move takes each call as the source serves it.
pub(crate) fn visit_translation(
    tx: &Connection,
    reference: &str,
    reply_method_enabled: bool,
    turn_end_stamps: bool,
    mut add: impl FnMut(&str, &str, String, bool, bool) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let json = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut query = tx.prepare(
        "SELECT kind,id,CASE WHEN length(CAST(facts AS BLOB)) <= ?2 THEN facts END
         FROM harness_runner_imported_display WHERE session_ref=?1 AND kind NOT IN ('reply_method','turn_end_word',?3)
        ORDER BY kind,id",
    )?;
    let mut rows = query.query(params![reference, FACT_BYTES as i64, kept_calls::KIND])?;
    while let Some(row) = rows.next()? {
        let kind: String = row.get(0)?;
        let id: String = row.get(1)?;
        let value: Option<String> = row.get(2)?;
        let value = value.ok_or_else(|| {
            rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(
                "imported display facts exceed the move byte limit",
            )))
        })?;
        add(&kind, &id, value, false, false)?;
    }

    let mut query = tx.prepare(&format!("{DELIVERIES} ORDER BY 9,d.rowid"))?;
    let mut rows = query.query([reference])?;
    let mut previous = String::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(8)?;
        add(
            "message",
            &id,
            serde_json::to_string(&delivery(row)?).map_err(json)?,
            previous != id,
            true,
        )?;
        previous = id;
    }
    let mut query = tx.prepare(
        "SELECT native_mid,run_id,tool_call_id,json_extract(record,'$.cut_cause')
        FROM harness_runner_call WHERE session_ref=?1 AND json_type(record,'$.cut_cause')='text'
        ORDER BY native_mid,run_id,slot",
    )?;
    let mut rows = query.query([reference])?;
    previous.clear();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let call = CutCall {
            run: row.get(1)?,
            call: row.get(2)?,
            cause: row.get(3)?,
        };
        add(
            "cut_calls",
            &id,
            serde_json::to_string(&call).map_err(json)?,
            previous != id,
            true,
        )?;
        previous = id;
    }
    let mut query = tx.prepare(
        "SELECT run_id,json_extract(record,'$.rich_ui') FROM harness_runner_run
        WHERE session_ref=?1 AND json_type(record,'$.rich_ui')='object'",
    )?;
    let mut rows = query.query([reference])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        add("rich_ui", &id, row.get(1)?, true, false)?;
    }
    if reply_method_enabled {
        visit_reply_methods(tx, reference, |mid, method| {
            add("reply_method", mid, encode_method(method)?, true, false)
        })?;
    }
    if turn_end_stamps {
        visit_turn_end_words(tx, reference, |mid, word| {
            add("turn_end_word", mid, encode_stamp(word)?, true, false)
        })?;
    }
    Ok(())
}

/// The sends that wrote the messages `moved`, each looked up by its message: the work follows
/// these messages, not everything the chat ever had. The runner itself reads them, to know a
/// notice from a person's words. What is served beside a message moves on its own
/// (`store::moved_messages`). `add` gets a message id, a value and whether the value is one
/// element of an array.
pub(crate) fn visit_moved<'a>(
    tx: &Connection,
    reference: &str,
    moved: impl Iterator<Item = &'a str>,
    mut add: impl FnMut(&str, String, bool) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let json = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut imported = tx.prepare(
        "SELECT CASE WHEN length(CAST(facts AS BLOB)) <= ?3 THEN facts END
         FROM harness_runner_imported_display WHERE session_ref=?1 AND kind='message' AND id=?2",
    )?;
    let mut sends = tx.prepare(DELIVERIES_OF)?;
    for mid in moved {
        // A message's own records take the place of what an earlier move brought for it.
        let mut own = sends.query(params![reference, mid])?;
        let mut sent = false;
        while let Some(row) = own.next()? {
            sent = true;
            let value = serde_json::to_string(&delivery(row)?).map_err(json)?;
            add(mid, value, true)?;
        }
        if sent {
            continue;
        }
        let found: Option<Option<String>> = imported
            .query_row(params![reference, mid, FACT_BYTES as i64], |row| row.get(0))
            .optional()?;
        match found {
            Some(Some(facts)) => add(mid, facts, false)?,
            Some(None) => {
                return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                    std::io::Error::other("imported display facts exceed the move byte limit"),
                )))
            }
            None => {}
        }
    }
    Ok(())
}

pub(crate) fn visit_reply_methods(
    tx: &Connection,
    reference: &str,
    mut add: impl FnMut(&str, ReplyMethod) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let mut query = tx.prepare(
        "SELECT f.id,CASE WHEN length(CAST(f.facts AS BLOB)) <= ?2 THEN f.facts END
         FROM harness_runner_imported_display AS f
         WHERE f.session_ref=?1 AND f.kind='reply_method' AND EXISTS (
            SELECT 1 FROM harness_runner_entry AS e
            WHERE e.session_ref=f.session_ref AND e.mid=f.id AND e.role='assistant' AND e.origin='host'
            AND e.lineage=(SELECT json_extract(record,'$.lineage')
                FROM harness_runner_session WHERE session_ref=?1)
         ) ORDER BY f.id",
    )?;
    let mut rows = query.query(params![reference, FACT_BYTES as i64])?;
    while let Some(row) = rows.next()? {
        let mid: String = row.get(0)?;
        let value: String = row.get(1)?;
        let method: String = serde_json::from_str(&value)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        if let Some(method) = reply_method::known(&method) {
            add(&mid, method)?;
        }
    }
    visit_local_reply_methods(tx, reference, add)
}

pub(crate) fn encode_method(method: ReplyMethod) -> rusqlite::Result<String> {
    serde_json::to_string(&method)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

pub(crate) fn encode_stamp(word: &TurnEndStamp) -> rusqlite::Result<String> {
    serde_json::to_string(word)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

pub(crate) fn decode_stamp(raw: &str) -> Option<TurnEndStamp> {
    serde_json::from_str(raw)
        .ok()
        .and_then(turn_end_stamp::decode)
}

/// Visit stamps for the messages that a change of harness may remap, including
/// messages that already came from another harness or another computer.
pub(crate) fn visit_turn_end_words(
    tx: &Connection,
    reference: &str,
    mut add: impl FnMut(&str, &TurnEndStamp) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let mut query = tx.prepare(
        "SELECT f.id,f.facts FROM harness_runner_imported_display f
          WHERE f.session_ref=?1 AND f.kind='turn_end_word' AND NOT EXISTS (
            SELECT 1 FROM harness_runner_moved_message m WHERE m.session_ref=f.session_ref AND m.mid=f.id
              AND json_type(m.beside,'$.turn_end_word') IS NOT NULL)
         UNION ALL
         SELECT mid,beside -> '$.turn_end_word' FROM harness_runner_moved_message
          WHERE session_ref=?1 AND json_type(beside,'$.turn_end_word') IS NOT NULL",
    )?;
    let mut rows = query.query([reference])?;
    while let Some(row) = rows.next()? {
        if let Some(word) = decode_stamp(row.get_ref(1)?.as_str()?) {
            add(row.get_ref(0)?.as_str()?, &word)?;
        }
    }
    visit_local_turn_end_words(tx, reference, add)
}

/// A harness change keeps the stamp beside the row. When moving a chat to
/// another computer, export it as a display fact instead.
pub(super) fn remove_beside_stamps(tx: &Connection, snapshot: &mut Snapshot) -> Result<(), Error> {
    let Some(table) = snapshot.tables.get_mut("harness_runner_moved_message") else {
        return Ok(());
    };
    let beside_column = table.column("beside")?;
    let mut remove = tx.prepare("SELECT json_remove(?1,'$.turn_end_word')")?;
    for row in &mut table.rows {
        if let Some(Cell::Text(raw)) = row.get_mut(beside_column) {
            if raw.contains("\"turn_end_word\":") {
                *raw = remove.query_row([&*raw], |row| row.get(0))?;
            }
        }
    }
    Ok(())
}

fn visit_local_turn_end_words(
    tx: &Connection,
    reference: &str,
    mut add: impl FnMut(&str, &TurnEndStamp) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let mut query = tx.prepare(
        "SELECT e.mid,e.ordinal,e.run_id FROM harness_runner_entry e
         JOIN harness_runner_run r ON r.session_ref=e.session_ref AND r.run_id=e.run_id
         WHERE e.session_ref=?1 AND e.role='assistant' AND e.origin='host'
           AND json_type(r.summary,'$.turn_end_stamp')='object'
           AND NOT EXISTS (SELECT 1 FROM harness_runner_moved_message m
                           WHERE m.session_ref=e.session_ref AND m.mid=e.mid)
           AND NOT EXISTS (SELECT 1 FROM harness_runner_imported_display f
                           WHERE f.session_ref=e.session_ref AND f.kind='turn_end_word' AND f.id=e.mid)
         ORDER BY e.run_id,e.ordinal",
    )?;
    let mut runs =
        tx.prepare("SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2")?;
    let mut rows = query.query([reference])?;
    let mut previous: Option<(String, RunStamp)> = None;
    while let Some(row) = rows.next()? {
        let run: String = row.get(2)?;
        if previous.as_ref().is_none_or(|(id, _)| id != &run) {
            let raw: String = runs.query_row(params![reference, &run], |r| r.get(0))?;
            let stamps = serde_json::from_str(&raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            previous = Some((run, stamps));
        }
        let ordinal = crate::sqlite_integer::read_u64(row, 1)?;
        if let Some(word) = previous.as_ref().and_then(|(_, run)| run.at(ordinal)) {
            add(row.get_ref(0)?.as_str()?, word)?;
        }
    }
    Ok(())
}

/// A move carries facts for source messages, not the source's plans or its run
/// records. Read ordinals and run boundaries from the runner index, never host bodies.
fn visit_local_reply_methods(
    tx: &Connection,
    reference: &str,
    mut add: impl FnMut(&str, ReplyMethod) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let mut query = tx.prepare(
        "SELECT e.mid,e.ordinal,e.run_id FROM harness_runner_entry AS e
         JOIN harness_runner_run AS r ON r.session_ref=e.session_ref AND r.run_id=e.run_id
         WHERE e.session_ref=?1 AND e.role='assistant' AND e.origin='host'
         AND e.lineage=(SELECT json_extract(record,'$.lineage')
             FROM harness_runner_session WHERE session_ref=?1)
         AND (json_type(r.summary,'$.reply_method')='text'
              OR json_type(r.summary,'$.reply_method_steps')='array')
         AND NOT EXISTS (SELECT 1 FROM harness_runner_imported_display AS f
             WHERE f.session_ref=e.session_ref AND f.kind='reply_method' AND f.id=e.mid)
         ORDER BY e.run_id,e.ordinal",
    )?;
    let mut runs =
        tx.prepare("SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2")?;
    let mut rows = query.query([reference])?;
    let mut previous: Option<(String, Recorded)> = None;
    while let Some(row) = rows.next()? {
        let run: String = row.get(2)?;
        if previous.as_ref().is_none_or(|(id, _)| id != &run) {
            let raw: String = runs.query_row(params![reference, &run], |r| r.get(0))?;
            let stamp = serde_json::from_str(&raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            previous = Some((run, stamp));
        }
        let ordinal = crate::sqlite_integer::read_u64(row, 1)?;
        if let Some(method) = previous.as_ref().and_then(|(_, run)| run.at(ordinal)) {
            let mid: String = row.get(0)?;
            add(&mid, method)?;
        }
    }
    Ok(())
}

pub(super) fn validate(snapshot: &Snapshot) -> Result<(), Error> {
    if let Some(data) = snapshot.tables.get(TABLE) {
        for row in &data.rows {
            let [Cell::Text(kind), Cell::Text(id), Cell::Text(facts)] = row.as_slice() else {
                return Err(invalid("malformed imported display facts"));
            };
            if id.is_empty() {
                return Err(invalid("imported display facts have no id"));
            }
            match kind.as_str() {
                "message" => {
                    serde_json::from_str::<Vec<Delivery>>(facts)?;
                }
                "rich_ui" => {
                    serde_json::from_str::<RichUiStamp>(facts)?;
                }
                CHANGED_BY => {
                    let modules: Vec<String> = serde_json::from_str(facts)?;
                    cortexkit_role_llm_runner::hooked_message::check_changed_by(&modules)
                        .map_err(invalid)?;
                }
                "cut_calls" => {
                    serde_json::from_str::<Vec<CutCall>>(facts)?;
                }
                "reply_method" => {
                    serde_json::from_str::<ReplyMethod>(facts)?;
                }
                "turn_end_word" => {
                    serde_json::from_str::<Option<String>>(facts)?;
                }
                kept_calls::KIND => {
                    serde_json::from_str::<Vec<KeptCall>>(facts)?;
                }
                _ => return Err(invalid("unknown imported display fact kind")),
            }
        }
    }
    Ok(())
}
