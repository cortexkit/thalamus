use super::{
    rows::{Cell, Table},
    *,
};
use crate::runner::{
    harness_move::sealed_list::Read,
    reply_method::{self, Recorded, ReplyMethod},
    store::records::SendFacts,
};
use cortexkit_role_llm_runner::{message_marks::MessageMarks, rich_ui::RichUiStamp};

const TABLE: &str = "harness_runner_imported_display";
pub(crate) const FACT_BYTES: usize = 4 * 1024 * 1024;
const DELIVERIES: &str = "SELECT COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')),
        json_extract(s.record,'$.client_message_id'), json_extract(s.record,'$.marks'),
        json_extract(s.record,'$.send_id'), json_extract(d.receipt,'$.request.text'),
        json_extract(s.record,'$.delivered.as'), json_extract(d.receipt,'$.request.text_sha256'),
        json_extract(d.receipt,'$.host_metadata.message_id'),
        json_extract(s.record,'$.ordered.template'), COALESCE(json_extract(s.record,'$.notice_maps'),0)
    FROM harness_runner_send s JOIN harness_delivery d ON d.id=json_extract(s.record,'$.delivery_id')
    WHERE s.session_ref=?1 AND json_type(d.receipt,'$.host_metadata.message_id')='text'";

/// [`DELIVERIES`] for message `?2`, found from the delivery that wrote it: the other order
/// walks every send of the session. `+d.id` lets SQLite match the send index's expression.
const DELIVERIES_OF: &str = "SELECT COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')),
        json_extract(s.record,'$.client_message_id'), json_extract(s.record,'$.marks'),
        json_extract(s.record,'$.send_id'), json_extract(d.receipt,'$.request.text'),
        json_extract(s.record,'$.delivered.as'), json_extract(d.receipt,'$.request.text_sha256'),
        json_extract(d.receipt,'$.host_metadata.message_id'),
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
        template: row.get(8)?,
        notice_maps: row.get(9)?,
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
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CutCall {
    pub run: String,
    pub call: String,
    pub cause: String,
}

pub(super) fn collect(tx: &Transaction<'_>, snapshot: &mut Snapshot) -> Result<(), Error> {
    let mut messages: BTreeMap<String, Vec<Delivery>> = BTreeMap::new();
    if matches!(
        snapshot_treatment("harness_runner_send"),
        Some(SnapshotTreatment::Display)
    ) {
        let mut query = tx.prepare(&format!("{DELIVERIES} ORDER BY d.rowid"))?;
        let mut rows = query.query([&snapshot.session_ref])?;
        while let Some(row) = rows.next()? {
            messages
                .entry(row.get(7)?)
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
/// local value for a source key replaces its previously imported values.
pub(crate) fn visit_translation(
    tx: &Connection,
    reference: &str,
    reply_method_enabled: bool,
    mut add: impl FnMut(&str, &str, String, bool, bool) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let json = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut query = tx.prepare(
        "SELECT kind,id,CASE WHEN length(CAST(facts AS BLOB)) <= ?2 THEN facts END
        FROM harness_runner_imported_display WHERE session_ref=?1 AND kind!='reply_method'
        ORDER BY kind,id",
    )?;
    let mut rows = query.query(params![reference, FACT_BYTES as i64])?;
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

    let mut query = tx.prepare(&format!("{DELIVERIES} ORDER BY 8,d.rowid"))?;
    let mut rows = query.query([reference])?;
    let mut previous = String::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(7)?;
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
    Ok(())
}

/// [`visit_translation`] for the messages `moved` alone, each looked up by its id: the work
/// follows these messages, not everything the chat ever had. `add` gets a fact's kind, its
/// source id, its value and whether the value is one element of an array.
pub(crate) fn visit_moved<'a>(
    tx: &Connection,
    reference: &str,
    moved: impl Iterator<Item = &'a Read>,
    reply_method_enabled: bool,
    mut add: impl FnMut(&str, &str, String, bool) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let json = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut imported = tx.prepare(
        "SELECT CASE WHEN length(CAST(facts AS BLOB)) <= ?4 THEN facts END
         FROM harness_runner_imported_display WHERE session_ref=?1 AND kind=?2 AND id=?3",
    )?;
    let mut imported = |kind: &str, id: &str| -> rusqlite::Result<Option<String>> {
        let found: Option<Option<String>> = imported
            .query_row(params![reference, kind, id, FACT_BYTES as i64], |row| {
                row.get(0)
            })
            .optional()?;
        match found {
            Some(None) => Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                std::io::Error::other("imported display facts exceed the move byte limit"),
            ))),
            found => Ok(found.flatten()),
        }
    };
    let mut sends = tx.prepare(DELIVERIES_OF)?;
    let mut cuts = tx.prepare(
        "SELECT run_id,tool_call_id,json_extract(record,'$.cut_cause')
         FROM harness_runner_call WHERE session_ref=?1 AND native_mid=?2
           AND json_type(record,'$.cut_cause')='text' ORDER BY run_id,slot",
    )?;
    let mut runs = tx.prepare(
        "SELECT CASE WHEN json_type(record,'$.rich_ui')='object'
                     THEN json_extract(record,'$.rich_ui') END, summary
         FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
    )?;
    let mut run: Option<(String, Option<Recorded>)> = None;
    let mut stamped = std::collections::BTreeSet::new();
    for read in moved {
        let (mid, run_id) = (read.mid.as_str(), read.run.as_deref());
        // A message's own records take the place of what an earlier move brought for it.
        let mut own = sends.query(params![reference, mid])?;
        let mut sent = false;
        while let Some(row) = own.next()? {
            sent = true;
            let value = serde_json::to_string(&delivery(row)?).map_err(json)?;
            add("message", mid, value, true)?;
        }
        if !sent {
            if let Some(facts) = imported("message", mid)? {
                add("message", mid, facts, false)?;
            }
        }
        let mut own = cuts.query(params![reference, mid])?;
        let mut cut = false;
        while let Some(row) = own.next()? {
            cut = true;
            let call = CutCall {
                run: row.get(0)?,
                call: row.get(1)?,
                cause: row.get(2)?,
            };
            add(
                "cut_calls",
                mid,
                serde_json::to_string(&call).map_err(json)?,
                true,
            )?;
        }
        if !cut {
            if let Some(facts) = imported("cut_calls", mid)? {
                add("cut_calls", mid, facts, false)?;
            }
        }
        if let Some(run_id) = run_id {
            if run.as_ref().is_none_or(|(id, _)| id != run_id) {
                let found: Option<(Option<String>, Option<String>)> = runs
                    .query_row(params![reference, run_id], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .optional()?;
                let (stamp, summary) = found.unwrap_or_default();
                if stamped.insert(run_id.to_owned()) {
                    let stamp = match stamp {
                        Some(stamp) => Some(stamp),
                        None => imported("rich_ui", run_id)?,
                    };
                    if let Some(stamp) = stamp {
                        add("rich_ui", run_id, stamp, false)?;
                    }
                }
                let recorded = summary
                    .map(|raw| serde_json::from_str(&raw))
                    .transpose()
                    .map_err(json)?;
                run = Some((run_id.to_owned(), recorded));
            }
        }
        if !reply_method_enabled || !read.reply {
            continue;
        }
        let method = match imported("reply_method", mid)? {
            Some(method) => {
                reply_method::known(&serde_json::from_str::<String>(&method).map_err(json)?)
            }
            None => run_id
                .and(run.as_ref())
                .and_then(|(_, run)| run.as_ref()?.at(read.ordinal)),
        };
        if let Some(method) = method {
            add("reply_method", mid, encode_method(method)?, false)?;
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
                "cut_calls" => {
                    serde_json::from_str::<Vec<CutCall>>(facts)?;
                }
                "reply_method" => {
                    serde_json::from_str::<ReplyMethod>(facts)?;
                }
                _ => return Err(invalid("unknown imported display fact kind")),
            }
        }
    }
    Ok(())
}
