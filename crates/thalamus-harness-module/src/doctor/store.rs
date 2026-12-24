use super::{code, count, evidence, finding, open_regular, path_value, within, Paths, Targets};
use cortexkit_doctor::{Finding, PathCategory};
use rusqlite::{Connection, OpenFlags};
use std::io::{self, Read};
use std::path::Path;
use thalamus_harness_runner::payer::store as payer;

pub(super) fn check(paths: &Paths, out: &mut Vec<Finding>) {
    let mut in_use = Targets::default();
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
            Err(error) => unreadable.push([
                ("store", value()),
                ("reason", code(unreadable_reason(error.as_ref()))),
            ]),
            Ok(Store::InUse) => in_use.push([("store", value())]),
            Ok(Store::Missing) if path == paths.store => main_missing = true,
            Ok(Store::Missing) => (),
            Ok(Store::Versions(versions)) => {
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
    in_use.report(out, "store.in_use");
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

/// Whether the file itself is damaged, or the system refused to read it. A file too short
/// for SQLite's header is a damaged one.
fn unreadable_reason(error: &(dyn std::error::Error + 'static)) -> &'static str {
    match error.downcast_ref::<io::Error>() {
        Some(error) if error.kind() != io::ErrorKind::UnexpectedEof => "not_readable",
        _ => "damaged",
    }
}

enum Store {
    Missing,
    InUse,
    // Only chains ahead of this binary are retained.
    Versions(Vec<(&'static str, u64, u32)>),
}

fn inspect(
    path: &Path,
    home: &Path,
    chains: Vec<(&'static str, u32)>,
) -> Result<Store, crate::Error> {
    let parent = path
        .parent()
        .expect("module stores have a parent directory");
    let parent = match within(parent, home) {
        Ok(parent) => parent,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Store::Missing),
        Err(error) => return Err(error.into()),
    };
    let path = parent.join(path.file_name().expect("module stores have a file name"));
    // Check sidecars even if the main file is absent. A dangling symlink at a
    // sidecar name also counts as present; doctor never tries to recover a store.
    if sidecars(&path)? {
        return Ok(Store::InUse);
    }
    let resolved = match within(&path, home) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Store::Missing),
        Err(error) => return Err(error.into()),
    };
    if path != resolved && sidecars(&resolved)? {
        return Ok(Store::InUse);
    }

    let mut header = [0; 64];
    open_regular(&resolved)?.read_exact(&mut header)?;
    if !header.starts_with(b"SQLite format 3\0") {
        return Err("unrecognized SQLite header".into());
    }
    // The pinned header field is not the module's chain version, which lives in
    // cortexkit_schema_version (there are several independent chains per store).
    let _user_version = u32::from_be_bytes(header[60..64].try_into().unwrap());
    if sidecars(&path)? || (path != resolved && sidecars(&resolved)?) {
        return Ok(Store::InUse);
    }
    let connection = Connection::open_with_flags(
        immutable_uri(&resolved)?,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    // An immutable reader never uses the live writer's lock or its WAL. If the
    // writer started during this inspection, don't report the old snapshot.
    let versions = ahead_versions(&connection, chains);
    if sidecars(&path)? || (path != resolved && sidecars(&resolved)?) {
        return Ok(Store::InUse);
    }
    Ok(Store::Versions(versions?))
}

/// Whether the OpenCode database at `path` holds a chat. One that can't be read may.
pub(super) fn opencode_chats(path: &Path) -> bool {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return false,
        _ => {}
    }
    let read = || -> Result<bool, crate::Error> {
        // The data folder can lie behind a link, which SQLite is told not to follow.
        let path = path.canonicalize()?;
        if sidecars(&path)? {
            return Ok(true);
        }
        let connection = Connection::open_with_flags(
            immutable_uri(&path)?,
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        connection.pragma_update(None, "trusted_schema", false)?;
        Ok(
            connection.query_row("SELECT EXISTS(SELECT 1 FROM session_v2)", [], |row| {
                row.get(0)
            })?,
        )
    };
    read().unwrap_or(true)
}

fn sidecars(path: &Path) -> io::Result<bool> {
    for suffix in ["-wal", "-shm"] {
        let mut sibling = path.as_os_str().to_os_string();
        sibling.push(suffix);
        match std::fs::symlink_metadata(sibling) {
            Ok(_) => return Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

fn immutable_uri(path: &Path) -> Result<String, crate::Error> {
    use std::fmt::Write;

    let path = path.to_str().ok_or("SQLite path is not UTF-8")?;
    #[cfg(windows)]
    let path = path
        .strip_prefix(r"\\?\")
        .unwrap_or(path)
        .replace('\\', "/");
    let mut uri = String::from("file:");
    #[cfg(windows)]
    uri.push('/');
    for byte in path.bytes() {
        if byte.is_ascii_alphanumeric() || b"/:-_.".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").unwrap();
        }
    }
    uri.push_str("?mode=ro&immutable=1");
    Ok(uri)
}

fn ahead_versions(
    connection: &Connection,
    chains: Vec<(&'static str, u32)>,
) -> rusqlite::Result<Vec<(&'static str, u64, u32)>> {
    connection.pragma_update(None, "trusted_schema", false)?;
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
