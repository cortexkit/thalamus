use super::{causes::Problem, code, count, evidence, finding, path_value, within, Paths, Targets};
use cortexkit_doctor::store::{NotRead, Store, READ_PRAGMAS};
use cortexkit_doctor::{Finding, PathCategory};
use cortexkit_store::{causes::database_newer, sqlite_error_cause, StoreError};
use rusqlite::config::DbConfig;
use rusqlite::{Connection, OpenFlags};
use std::io;
use std::path::Path;
use thalamus_harness_runner::payer::store as payer;

pub(super) fn check(paths: &Paths, out: &mut Vec<Finding>) {
    let mut skipped = Vec::<Finding>::new();
    let mut unreadable = Targets::default();
    let mut ahead = Targets::default();
    let mut main_missing = false;
    let payer_path = payer::path(paths.root());
    for (path, chains) in [
        (paths.store.as_path(), crate::cli::chain_versions()),
        (payer_path.as_path(), payer::chain_versions().collect()),
    ] {
        let value = || path_value(path, PathCategory::Data);
        match inspect(path, &paths.data_home, chains) {
            Err(error) => {
                unreadable.push([("store", value()), ("reason", code("not_readable"))]);
                if error.kind() == io::ErrorKind::PermissionDenied && error.raw_os_error().is_some()
                {
                    unreadable.cause(Problem::FolderClosed(path.parent().unwrap()));
                } else {
                    unreadable.cause(StoreError::Io(error).cause(crate::MODULE_ID));
                }
            }
            Ok(Inspection::Skipped(reason)) => {
                let finding = reason.finding();
                if !skipped.iter().any(|other| other.id() == finding.id()) {
                    skipped.push(finding);
                }
            }
            Ok(Inspection::Missing) if path == paths.store => main_missing = true,
            Ok(Inspection::Missing) => (),
            Ok(Inspection::Read(Err(error))) => {
                let cause = match error {
                    ReadError::Sqlite(error) => sqlite_error_cause(&error, crate::MODULE_ID),
                    ReadError::Empty => {
                        StoreError::Damaged("empty database".into()).cause(crate::MODULE_ID)
                    }
                };
                // Keep the legacy SQLite evidence code for callers that don't read causes.
                unreadable.push([("store", value()), ("reason", code("damaged"))]);
                unreadable.cause(cause);
            }
            Ok(Inspection::Read(Ok(versions))) => {
                if !versions.is_empty() {
                    ahead.cause(database_newer(crate::MODULE_ID));
                }
                for (chain, recorded, supported) in versions {
                    ahead.push([
                        ("store", value()),
                        ("chain", code(chain)),
                        ("recorded", count(recorded)),
                        ("supported", count(supported.into())),
                    ]);
                }
            }
        }
    }
    out.extend(skipped);
    if main_missing {
        finding(
            out,
            "store.missing",
            evidence([
                ("count", count(1)),
                ("store", path_value(&paths.store, PathCategory::Data)),
            ]),
        );
    }
    ahead.report(out, "store.schema_ahead");
    unreadable.report(out, "store.unreadable");
}

enum ReadError {
    Empty,
    Sqlite(rusqlite::Error),
}

type Versions = Vec<(&'static str, u64, u32)>;

enum Inspection {
    Missing,
    Skipped(NotRead),
    Read(Result<Versions, ReadError>),
}

fn inspect(path: &Path, home: &Path, chains: Vec<(&'static str, u32)>) -> io::Result<Inspection> {
    let parent = path
        .parent()
        .expect("module stores have a parent directory");
    let parent = match within(parent, home) {
        Ok(parent) => parent,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Inspection::Missing),
        Err(error) => return Err(error),
    };
    let path = parent.join(path.file_name().expect("module stores have a file name"));
    let result = Store::new(path).read(|uri| {
        let connection = open_read_only(uri).map_err(ReadError::Sqlite)?;
        let pages: i64 = connection
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .map_err(ReadError::Sqlite)?;
        if pages == 0 {
            return Err(ReadError::Empty);
        }
        ahead_versions(&connection, chains).map_err(ReadError::Sqlite)
    });
    Ok(match result {
        Ok(None) => Inspection::Missing,
        Ok(Some(versions)) => Inspection::Read(versions),
        Err(reason) => Inspection::Skipped(reason),
    })
}

fn open_read_only(uri: &str) -> rusqlite::Result<Connection> {
    let connection = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    connection.execute_batch(READ_PRAGMAS)?;
    Ok(connection)
}

/// Whether the OpenCode database at `path` holds a chat. One that can't be read may.
pub(super) fn opencode_chats(path: &Path, home: &Path) -> bool {
    let parent = match within(path.parent().unwrap(), home) {
        Ok(parent) => parent,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return false,
        Err(_) => return true,
    };
    let store = Store::new(parent.join(path.file_name().unwrap()));
    !matches!(
        store.read(|uri| {
            open_read_only(uri)?.query_row("SELECT EXISTS(SELECT 1 FROM session_v2)", [], |row| {
                row.get(0)
            })
        }),
        Ok(None | Some(Ok(false)))
    )
}

fn ahead_versions(
    connection: &Connection,
    chains: Vec<(&'static str, u32)>,
) -> rusqlite::Result<Vec<(&'static str, u64, u32)>> {
    let recorded: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'cortexkit_schema_version' AND type = 'table')", [], |row| row.get(0),
    )?;
    let mut result = Vec::new();
    if recorded {
        let mut query = connection
            .prepare("SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace = ?1")?;
        for (chain, supported) in chains {
            let version = query.query_row([chain], |row| {
                crate::sqlite_integer::read_optional_u64(row, 0)
            })?;
            if let Some(recorded) = version.filter(|version| *version > u64::from(supported)) {
                result.push((chain, recorded, supported));
            }
        }
    }
    Ok(result)
}
