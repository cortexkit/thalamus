use rusqlite::{Error, Result, Row};
use std::num::TryFromIntError;

pub fn sql_i64(value: impl TryInto<i64, Error = TryFromIntError>) -> Result<i64> {
    value
        .try_into()
        .map_err(|err| Error::ToSqlConversionFailure(Box::new(err)))
}

pub fn optional_sql_i64(value: Option<u64>) -> Result<Option<i64>> {
    value.map(sql_i64).transpose()
}

fn unsigned<T: TryFrom<i64>>(value: i64, column: usize) -> Result<T> {
    T::try_from(value).map_err(|_| Error::IntegralValueOutOfRange(column, value))
}

pub fn read_u64(row: &Row<'_>, column: usize) -> Result<u64> {
    unsigned(row.get(column)?, column)
}

pub fn read_optional_u64(row: &Row<'_>, column: usize) -> Result<Option<u64>> {
    row.get::<_, Option<i64>>(column)?
        .map(|value| unsigned(value, column))
        .transpose()
}

pub fn read_usize(row: &Row<'_>, column: usize) -> Result<usize> {
    unsigned(row.get(column)?, column)
}
