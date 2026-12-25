//! One row of a chat's database, and its form in the stream:
//!
//! ```json
//! {"id":"<table>/<key>","table":"…","key":…,"row":{"<column>":…}}
//! ```
//!
//! An integer, a real and a text stand as themselves, SQL's NULL as `null`, and a blob as
//! `{"b64":"…"}`. The columns keep the order their table declares, so the same row always
//! gives the same bytes.
use super::{unsupported, Column, SourceError, Table};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::types::{ToSql, ToSqlOutput, ValueRef};
use serde::de::{Deserializer, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

/// The key of a row. An integer comes before any text, as in SQLite.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Key {
    Number(i64),
    Text(String),
}

impl Key {
    pub(super) fn of(value: Column) -> Result<Self, SourceError> {
        match value {
            Column::Integer(number) => Ok(Self::Number(number)),
            Column::Text(text) => Ok(Self::Text(text)),
            _ => Err(unsupported("a row's key is neither a number nor a text")),
        }
    }

    /// The key that a record id ends with, read as `like` is.
    pub(super) fn named(text: &str, like: Option<&Key>) -> Self {
        match (like, text.parse()) {
            (Some(Key::Text(_)), _) | (_, Err(_)) => Self::Text(text.to_owned()),
            (_, Ok(number)) => Self::Number(number),
        }
    }
}

impl std::fmt::Display for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(number) => write!(f, "{number}"),
            Self::Text(text) => f.write_str(text),
        }
    }
}

impl ToSql for Key {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        match self {
            Self::Number(number) => number.to_sql(),
            Self::Text(text) => text.to_sql(),
        }
    }
}

/// One row, with its columns in the order of their table.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub key: Key,
    pub columns: Vec<(String, Column)>,
}

impl Row {
    pub(super) fn read(table: &Table, row: &rusqlite::Row<'_>) -> Result<Self, SourceError> {
        let mut columns = Vec::with_capacity(table.columns.len());
        let mut key = None;
        for (at, name) in table.columns.iter().enumerate() {
            let value = match row.get_ref(at).map_err(super::busy)? {
                ValueRef::Text(bytes) => std::str::from_utf8(bytes)
                    .map(|text| Column::Text(text.to_owned()))
                    .map_err(|_| {
                        unsupported(format!(
                            "table {} holds a text that isn't UTF-8",
                            table.name
                        ))
                    })?,
                ValueRef::Real(number) if !number.is_finite() => {
                    return Err(unsupported(format!(
                        "table {} holds an infinite number",
                        table.name
                    )))
                }
                ValueRef::Null => Column::Null,
                ValueRef::Integer(number) => Column::Integer(number),
                ValueRef::Real(number) => Column::Real(number),
                ValueRef::Blob(bytes) => Column::Blob(bytes.to_vec()),
            };
            if *name == table.key {
                key = Some(Key::of(value.clone())?);
            }
            columns.push((name.clone(), value));
        }
        Ok(Self {
            key: key.ok_or_else(|| unsupported("a table's key is a generated column"))?,
            columns,
        })
    }

    /// Column `name`, if the row has it.
    pub fn get(&self, name: &str) -> Option<&Column> {
        self.columns
            .iter()
            .find(|(column, _)| column == name)
            .map(|(_, value)| value)
    }

    /// Give column `name` another value. A column the row doesn't have is left out.
    pub fn set(&mut self, name: &str, value: Column) {
        if let Some((_, held)) = self.columns.iter_mut().find(|(column, _)| column == name) {
            *held = value;
        }
    }

    /// About how much memory the row's values take.
    pub(super) fn size(&self) -> usize {
        self.columns
            .iter()
            .map(|(_, value)| match value {
                Column::Text(text) => text.len(),
                Column::Blob(bytes) => bytes.len(),
                _ => 8,
            })
            .sum()
    }

    pub(super) fn encode(&self, table: &str, id: &str) -> Result<Vec<u8>, SourceError> {
        let mut out = Vec::with_capacity(self.size() * 4 / 3 + 64 * (self.columns.len() + 1));
        out.extend_from_slice(b"{\"id\":");
        put(&mut out, &Json::from(id));
        out.extend_from_slice(b",\"table\":");
        put(&mut out, &Json::from(table));
        out.extend_from_slice(b",\"key\":");
        match &self.key {
            Key::Number(number) => put(&mut out, &Json::from(*number)),
            Key::Text(text) => put(&mut out, &Json::from(text.as_str())),
        }
        out.extend_from_slice(b",\"row\":{");
        for (at, (name, value)) in self.columns.iter().enumerate() {
            if at > 0 {
                out.push(b',');
            }
            put(&mut out, &Json::from(name.as_str()));
            out.push(b':');
            match value {
                Column::Null => out.extend_from_slice(b"null"),
                Column::Integer(number) => put(&mut out, &Json::from(*number)),
                Column::Real(number) => put(&mut out, &Json::from(*number)),
                Column::Text(text) => put(&mut out, &Json::from(text.as_str())),
                Column::Blob(bytes) => {
                    out.extend_from_slice(b"{\"b64\":\"");
                    out.extend_from_slice(STANDARD.encode(bytes).as_bytes());
                    out.extend_from_slice(b"\"}");
                }
            }
        }
        out.extend_from_slice(b"}}");
        Ok(out)
    }
}

fn put(out: &mut Vec<u8>, value: &Json) {
    serde_json::to_writer(out, value).expect("a value encodes into memory");
}

/// A `record_put` payload read back.
#[derive(Deserialize)]
pub(crate) struct Record {
    pub id: String,
    pub table: String,
    pub key: Key,
    #[serde(rename = "row")]
    pub columns: Columns,
}

pub(crate) struct Columns(pub Vec<(String, Column)>);

impl<'de> Deserialize<'de> for Columns {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        struct InOrder;
        impl<'de> Visitor<'de> for InOrder {
            type Value = Columns;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a row's columns by name")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Columns, M::Error> {
                let mut columns = Vec::new();
                while let Some(name) = map.next_key::<String>()? {
                    let value = column(map.next_value()?).map_err(serde::de::Error::custom)?;
                    columns.push((name, value));
                }
                Ok(Columns(columns))
            }
        }
        decoder.deserialize_map(InOrder)
    }
}

/// The value of a column from its form in the stream.
fn column(value: Json) -> Result<Column, &'static str> {
    const FORM: &str = "a column has a value of an unknown form";
    Ok(match value {
        Json::Null => Column::Null,
        Json::String(text) => Column::Text(text),
        Json::Number(number) => match (number.as_i64(), number.as_f64()) {
            (Some(number), _) => Column::Integer(number),
            (None, Some(number)) => Column::Real(number),
            _ => return Err(FORM),
        },
        Json::Object(mut fields) => match (fields.remove("b64"), fields.is_empty()) {
            (Some(Json::String(text)), true) => {
                Column::Blob(STANDARD.decode(text).map_err(|_| FORM)?)
            }
            _ => return Err(FORM),
        },
        _ => return Err(FORM),
    })
}
