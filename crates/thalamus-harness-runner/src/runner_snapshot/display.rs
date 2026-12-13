use super::{
    rows::{Cell, Table},
    *,
};
use crate::runner::store::records::SendFacts;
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

#[derive(Deserialize, Serialize)]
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
    if let Some(previous) = snapshot.tables.remove(TABLE) {
        for row in previous.rows {
            if let [Cell::Text(kind), Cell::Text(id), Cell::Text(value)] = row.as_slice() {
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
    mut add: impl FnMut(&str, &str, String, bool, bool) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let json = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut query = tx.prepare(
        "SELECT kind,id,CASE WHEN length(CAST(facts AS BLOB)) <= ?2 THEN facts END
        FROM harness_runner_imported_display WHERE session_ref=?1 ORDER BY kind,id",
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
                _ => return Err(invalid("unknown imported display fact kind")),
            }
        }
    }
    Ok(())
}
