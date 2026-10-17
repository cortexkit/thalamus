use std::{
    collections::BTreeMap,
    io::{Read, Write},
};

use rusqlite::types::ValueRef;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{fail, Result};

pub const MAGIC: &[u8; 8] = b"OCROWS\0\x01";
pub const FRAMING_VERSION: u8 = MAGIC[7];

/// SQLite storage classes, not interpreted JSON. Real values retain their IEEE bits;
/// RawText preserves even text that is not valid UTF-8.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Cell {
    Null,
    Integer(i64),
    Real(u64),
    Text(String),
    RawText(Vec<u8>),
    Blob(Vec<u8>),
}

impl rusqlite::ToSql for Cell {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::ToSqlOutput;
        Ok(match self {
            Self::Null => ToSqlOutput::Borrowed(ValueRef::Null),
            Self::Integer(n) => ToSqlOutput::Borrowed(ValueRef::Integer(*n)),
            Self::Real(n) => ToSqlOutput::Borrowed(ValueRef::Real(f64::from_bits(*n))),
            Self::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
            Self::RawText(b) => ToSqlOutput::Borrowed(ValueRef::Text(b)),
            Self::Blob(b) => ToSqlOutput::Borrowed(ValueRef::Blob(b)),
        })
    }
}

impl Cell {
    pub(crate) fn from_sql(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => Self::Null,
            ValueRef::Integer(value) => Self::Integer(value),
            ValueRef::Real(value) => Self::Real(value.to_bits()),
            ValueRef::Text(value) => match std::str::from_utf8(value) {
                Ok(value) => Self::Text(value.to_owned()),
                Err(_) => Self::RawText(value.to_vec()),
            },
            ValueRef::Blob(value) => Self::Blob(value.to_vec()),
        }
    }

    pub(crate) fn text(&self) -> Result<&str> {
        match self {
            Self::Text(value) => Ok(value),
            _ => fail("expected UTF-8 text key"),
        }
    }
}

pub type Row = BTreeMap<String, Cell>;

/// Row hash v1: SHA-256("oc-row-v1\0", column count u64be, sorted columns).
/// Each column is name length u64be + UTF-8 name + storage tag + value.
/// Tags: 0 NULL, 1 i64be, 2 IEEE f64 bits u64be, 3 text, 4 blob.
/// Text/blob values are length u64be + exact bytes. No JSON normalization occurs.
pub fn row_hash(row: &Row) -> String {
    let mut hash = Sha256::new();
    hash.update(b"oc-row-v1\0");
    hash.update((row.len() as u64).to_be_bytes());
    for (name, value) in row {
        field(&mut hash, name.as_bytes());
        match value {
            Cell::Null => hash.update([0]),
            Cell::Integer(value) => {
                hash.update([1]);
                hash.update(value.to_be_bytes());
            }
            Cell::Real(value) => {
                hash.update([2]);
                hash.update(value.to_be_bytes());
            }
            Cell::Text(value) => {
                hash.update([3]);
                field(&mut hash, value.as_bytes());
            }
            Cell::RawText(value) => {
                hash.update([3]);
                field(&mut hash, value);
            }
            Cell::Blob(value) => {
                hash.update([4]);
                field(&mut hash, value);
            }
        }
    }
    format!("{:x}", hash.finalize())
}

fn field(hash: &mut Sha256, bytes: &[u8]) {
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Record {
    Row {
        table: String,
        key: String,
        hash: String,
        row: Row,
    },
    Deleted {
        table: String,
        key: String,
        deleted: bool,
    },
}

impl Record {
    pub fn table_key(&self) -> (&str, &str) {
        match self {
            Self::Row { table, key, .. } | Self::Deleted { table, key, .. } => (table, key),
        }
    }
}

/// Frames are u64be byte length + one JSON value. Lengths are independent of
/// transport chunks; a cut ends after a whole frame, never inside a record.
pub(crate) fn write_frame(writer: &mut impl Write, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    writer.write_all(&(bytes.len() as u64).to_be_bytes())?;
    writer.write_all(&bytes)?;
    Ok(())
}

pub(crate) fn read_frame<T: serde::de::DeserializeOwned>(
    reader: &mut impl Read,
    remaining: &mut u64,
) -> Result<Option<T>> {
    if *remaining == 0 {
        return Ok(None);
    }
    if *remaining < 8 {
        return fail("truncated frame length");
    }
    let mut length = [0; 8];
    reader.read_exact(&mut length)?;
    *remaining -= 8;
    let length = u64::from_be_bytes(length);
    if length > *remaining {
        return fail("truncated frame body");
    }
    let mut body = reader.take(length);
    let value = serde_json::from_reader(&mut body)?;
    if body.limit() != 0 {
        return fail("frame has trailing bytes");
    }
    *remaining -= length;
    Ok(Some(value))
}

pub(crate) struct DigestWriter<W> {
    pub inner: W,
    pub length: u64,
    pub hash: Sha256,
}

impl<W: Write> Write for DigestWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let count = self.inner.write(bytes)?;
        self.hash.update(&bytes[..count]);
        self.length += count as u64;
        Ok(count)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}
