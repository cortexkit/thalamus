use super::*;
use crate::runner::store::dead_lines;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_compaction::view::AppliedView;
use cortexkit_role_llm_runner::{
    output_refs::{Descriptor, Record},
    run::RunUsage,
};
use rusqlite::types::{ToSqlOutput, Value as Sql};

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Table {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Cell>>,
}

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum Cell {
    Null,
    Integer(i64),
    Text(String),
    Blob { base64: String },
}

impl Cell {
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Text(value) => Some(value),
            _ => None,
        }
    }

    pub fn integer(&self) -> Option<i64> {
        match self {
            Self::Integer(value) => Some(*value),
            _ => None,
        }
    }

    fn from_sql(value: Sql) -> rusqlite::Result<Self> {
        Ok(match value {
            Sql::Null => Self::Null,
            Sql::Integer(n) => Self::Integer(n),
            Sql::Text(text) => Self::Text(text),
            Sql::Blob(blob) => Self::Blob {
                base64: STANDARD.encode(blob),
            },
            Sql::Real(_) => return Err(rusqlite::Error::InvalidQuery),
        })
    }
}

impl rusqlite::ToSql for Cell {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Null => ToSqlOutput::Owned(Sql::Null),
            Self::Integer(n) => (*n).into(),
            Self::Text(text) => text.as_str().into(),
            Self::Blob { base64 } => {
                ToSqlOutput::Owned(Sql::Blob(STANDARD.decode(base64).map_err(|error| {
                    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                })?))
            }
        })
    }
}

struct Column {
    name: String,
    ty: String,
    required: bool,
    key_order: i64,
}

fn key(table: &str) -> &'static str {
    if table == "runner_retention" {
        "session"
    } else {
        "session_ref"
    }
}

pub(super) fn remove(tx: &Transaction<'_>, reference: &str, table: &str) -> Result<(), Error> {
    tx.execute(
        &format!(
            "DELETE FROM {} WHERE {}=?1",
            move_sessions::quote(table),
            move_sessions::quote(key(table))
        ),
        [reference],
    )?;
    Ok(())
}

fn schema(tx: &Connection, table: &str) -> Result<Vec<Column>, Error> {
    let columns: Vec<Column> = tx
        .prepare("SELECT name,upper(type),\"notnull\",pk FROM pragma_table_info(?1) ORDER BY cid")?
        .query_map([table], |row| {
            Ok(Column {
                name: row.get(0)?,
                ty: row.get(1)?,
                required: row.get(2)?,
                key_order: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    if !columns
        .iter()
        .any(|column| column.name == key(table) && column.key_order > 0)
    {
        return Err(invalid(format!("{table} has no session key")));
    }
    Ok(columns
        .into_iter()
        .filter(|column| column.name != key(table))
        .collect())
}

pub(super) fn read(tx: &Transaction<'_>, reference: &str, table: &str) -> Result<Table, Error> {
    use move_sessions::quote;
    let schema = schema(tx, table)?;
    let mut keys: Vec<_> = schema
        .iter()
        .filter(|column| column.key_order > 0)
        .collect();
    keys.sort_unstable_by_key(|column| column.key_order);
    let order = keys
        .into_iter()
        .map(|column| quote(&column.name))
        .collect::<Vec<_>>()
        .join(",");
    let columns: Vec<_> = schema.into_iter().map(|column| column.name).collect();
    let list = columns
        .iter()
        .map(|name| {
            if table == "harness_runner_entry" && name == "raw" {
                "CASE WHEN origin='runner' THEN raw END".into()
            } else {
                quote(name)
            }
        })
        .collect::<Vec<_>>()
        .join(",");
    let list = if list.is_empty() { "1" } else { &list };
    let order = if order.is_empty() {
        String::new()
    } else {
        format!(" ORDER BY {order}")
    };
    let only_addressed = if table == "harness_runner_output_ref_content" {
        " AND sha256 IN (SELECT json_extract(r.value,'$.sha256')
              FROM harness_runner_output_ref_set s, json_each(s.records) r
             WHERE s.session_ref=?1 AND json_extract(r.value,'$.state') IN ('resolved','held'))"
    } else {
        ""
    };
    // A line that the session has left is deleted in several writes. Between two of them its
    // entries are there without its window, and nothing serves them any more. A chat that is just
    // being written here has no session row yet, and none of its lines is dead.
    let only_current = if dead_lines::holds_lines(table) {
        " AND lineage=coalesce((SELECT json_extract(record,'$.lineage')
              FROM harness_runner_session WHERE session_ref=?1),lineage)"
    } else {
        ""
    };
    let rows = tx
        .prepare(&format!(
            "SELECT {list} FROM {} WHERE {}=?1{only_addressed}{only_current}{order}",
            quote(table),
            quote(key(table))
        ))?
        .query_map([reference], |row| {
            (0..columns.len())
                .map(|i| Cell::from_sql(row.get(i)?))
                .collect()
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(Table { columns, rows })
}

pub(super) fn check(tx: &Connection, table: &str, data: &Table) -> Result<(), Error> {
    let expected = schema(tx, table)?;
    if !expected.iter().map(|column| &column.name).eq(&data.columns) {
        return Err(invalid(format!("{table} has incompatible columns")));
    }
    let key_columns: Vec<_> = expected
        .iter()
        .enumerate()
        .filter_map(|(i, column)| (column.key_order > 0).then_some(i))
        .collect();
    let mut keys = std::collections::HashSet::with_capacity(data.rows.len());
    for row in &data.rows {
        if row.len() != expected.len() {
            return Err(invalid(format!("{table} has a row of the wrong length")));
        }
        if !keys.insert(key_columns.iter().map(|&i| &row[i]).collect::<Vec<_>>()) {
            return Err(invalid(format!("{table} contains a duplicate key")));
        }
        for (cell, column) in row.iter().zip(&expected) {
            let valid = match (cell, column.ty.as_str()) {
                (Cell::Null, _) => !column.required && column.key_order == 0,
                (Cell::Text(_), "TEXT") | (Cell::Integer(_), "INTEGER") => true,
                (Cell::Blob { base64 }, "BLOB") => STANDARD.decode(base64).is_ok(),
                _ => false,
            };
            if !valid {
                return Err(invalid(format!(
                    "{table}.{} has an invalid value",
                    column.name
                )));
            }
            if let Cell::Text(text) = cell {
                check_json(table, &column.name, text)?;
            }
        }
    }
    Ok(())
}

// Match the types used when the runner reads these columns. Display facts and
// imported media have separate validators.
fn check_json(table: &str, column: &str, text: &str) -> Result<(), Error> {
    use crate::neutral::{
        notices::Outbox,
        store::SetupState,
        views::{Rendered, Views},
    };
    use crate::runner::{descriptor::Payload, media::StoredPart, store::window::WindowCut};

    fn decode<T: serde::de::DeserializeOwned>(text: &str) -> serde_json::Result<()> {
        serde_json::from_str::<T>(text).map(drop)
    }

    match (table, column) {
        ("harness_runner_entry", "raw")
        | ("harness_runner_window_transport" | "harness_runner_window_view", "record") => {
            decode::<Value>(text)
        }
        ("harness_runner_run_summary", "usage") => decode::<RunUsage>(text),
        ("harness_runner_entry_media", "parts") => decode::<Vec<StoredPart>>(text),
        ("harness_runner_entry_media", "payloads") => decode::<Vec<Payload>>(text),
        ("harness_runner_window", "cut") => decode::<WindowCut>(text),
        ("harness_runner_output_ref_set", "descriptor") => decode::<Descriptor>(text),
        ("harness_runner_output_ref_set", "records") => decode::<Vec<Record>>(text),
        ("runner_compaction_session", "views") => decode::<Views>(text),
        ("runner_compaction_session" | "runner_compaction_progress", "outbox") => {
            decode::<Outbox>(text)
        }
        ("runner_compaction_session" | "runner_compaction_progress", "setup") => {
            decode::<SetupState>(text)
        }
        ("runner_compaction_progress", "requests") => decode::<Vec<Rendered>>(text),
        ("runner_reply_view", "view") => decode::<AppliedView>(text),
        ("harness_runner_moved_message", "beside") => {
            decode::<crate::runner::store::moved_messages::Beside>(text)
        }
        _ => return Ok(()),
    }
    .map_err(|_| invalid(format!("{table}.{column} has an invalid JSON value")))
}

pub(super) fn insert(
    tx: &Transaction<'_>,
    reference: &str,
    table: &str,
    data: &Table,
) -> Result<(), Error> {
    use move_sessions::quote;
    let columns = std::iter::once(key(table))
        .chain(data.columns.iter().map(String::as_str))
        .map(quote)
        .collect::<Vec<_>>()
        .join(",");
    let slots = vec!["?"; data.columns.len() + 1].join(",");
    // Admission creates an active lifetime fence and marks reply digests current for
    // a new session. The source's fence and equivalent marker take precedence.
    let conflict = match table {
        "runner_retention" => " ON CONFLICT(session) DO UPDATE SET generation=excluded.generation,retired=excluded.retired",
        "harness_runner_resealed_replies" => " ON CONFLICT(session_ref) DO NOTHING",
        _ => "",
    };
    let mut statement = tx.prepare(&format!(
        "INSERT INTO {} ({columns}) VALUES ({slots}){conflict}",
        quote(table)
    ))?;
    for row in &data.rows {
        let parameters = std::iter::once(&reference as &dyn rusqlite::ToSql)
            .chain(row.iter().map(|cell| cell as &dyn rusqlite::ToSql));
        statement.execute(rusqlite::params_from_iter(parameters))?;
    }
    Ok(())
}

impl Table {
    pub fn column(&self, name: &str) -> Result<usize, Error> {
        self.columns
            .iter()
            .position(|column| column == name)
            .ok_or_else(|| invalid(format!("missing column {name}")))
    }
}
